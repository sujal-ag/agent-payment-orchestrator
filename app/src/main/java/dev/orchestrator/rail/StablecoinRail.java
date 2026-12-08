package dev.orchestrator.rail;

import dev.orchestrator.common.TxGuard;
import java.io.IOException;
import java.math.BigInteger;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.web3j.abi.FunctionEncoder;
import org.web3j.abi.FunctionReturnDecoder;
import org.web3j.abi.TypeReference;
import org.web3j.abi.datatypes.Address;
import org.web3j.abi.datatypes.Function;
import org.web3j.abi.datatypes.generated.Uint256;
import org.web3j.crypto.ContractUtils;
import org.web3j.crypto.Credentials;
import org.web3j.crypto.Hash;
import org.web3j.crypto.RawTransaction;
import org.web3j.crypto.TransactionEncoder;
import org.web3j.crypto.WalletUtils;
import org.web3j.protocol.Web3j;
import org.web3j.protocol.core.DefaultBlockParameterName;
import org.web3j.protocol.core.methods.request.Transaction;
import org.web3j.protocol.core.methods.response.TransactionReceipt;
import org.web3j.protocol.http.HttpService;
import org.web3j.utils.Numeric;

/**
 * ERC-20 transfers from one hot wallet. The nonce, signed transaction and hash are committed before the
 * broadcast. After a crash, recovery can only send those same bytes again, and a chain executes a given
 * (wallet, nonce) at most once.
 */
@Component
public class StablecoinRail implements SettlementRail {
    private static final Logger log = LoggerFactory.getLogger(StablecoinRail.class);
    private static final String TRANSFER_TOPIC = Hash.sha3String("Transfer(address,address,uint256)");
    static final BigInteger UNITS_PER_CENT = BigInteger.valueOf(10_000); // 6 decimals, 2 for cents
    private static final BigInteger TRANSFER_GAS = BigInteger.valueOf(100_000);
    private static final BigInteger DEPLOY_GAS = BigInteger.valueOf(2_000_000);
    private static final BigInteger PRIORITY_FEE = BigInteger.valueOf(1_000_000_000);      // 1 gwei
    private static final BigInteger MAX_GAS_PRICE = BigInteger.valueOf(200_000_000_000L);  // 200 gwei

    private final JdbcClient db;
    private final Web3j web3;
    private final Credentials wallet;
    private final long chainId;
    private final int confirmations;
    private final Duration receiptWait;
    private final String configuredToken;
    private volatile String token;

    StablecoinRail(JdbcClient db,
            @Value("${app.stablecoin.rpc-url}") String rpcUrl,
            @Value("${app.stablecoin.private-key}") String privateKey,
            @Value("${app.stablecoin.chain-id}") long chainId,
            @Value("${app.stablecoin.confirmations}") int confirmations,
            @Value("${app.stablecoin.receipt-wait}") Duration receiptWait,
            @Value("${app.stablecoin.token-address:}") String tokenAddress) {
        this.db = db;
        this.web3 = Web3j.build(new HttpService(rpcUrl));
        this.wallet = Credentials.create(privateKey);
        this.chainId = chainId;
        this.confirmations = confirmations;
        this.receiptWait = receiptWait;
        this.configuredToken = tokenAddress;
    }

    @Override public RailName name() { return RailName.STABLECOIN; }

    @Override
    public boolean supports(UUID merchantId) {
        return db.sql("SELECT wallet_address FROM merchants WHERE id = ? AND wallet_address IS NOT NULL")
                .param(merchantId).query(String.class).optional()
                .filter(WalletUtils::isValidAddress).isPresent();
    }

    @Override
    public Supplier<Prepared> prepare(Attempt attempt) {
        TxGuard.assertNoTransaction();
        String contract = token();
        BigInteger gasPrice = gasPrice();
        String merchant = db.sql("SELECT wallet_address FROM merchants WHERE id = ?")
                .param(attempt.merchantId()).query(String.class).single();
        String data = FunctionEncoder.encode(new Function("transfer",
                List.of(new Address(merchant), new Uint256(units(attempt))), List.of()));
        // Runs inside the caller's transaction: allocate a nonce under row lock and sign offline.
        return () -> {
            long nonce = db.sql("""
                    UPDATE wallet_nonces SET next_nonce = next_nonce + 1 WHERE wallet_address = ?
                    RETURNING next_nonce - 1""").param(wallet.getAddress()).query(Long.class).single();
            var raw = RawTransaction.createTransaction(BigInteger.valueOf(nonce), gasPrice, TRANSFER_GAS,
                    contract, BigInteger.ZERO, data);
            String signed = sign(raw);
            String hash = Hash.sha3(signed);
            return new Prepared(hash, nonce, signed, hash);
        };
    }

    @Override
    public RailResult submit(Attempt attempt) {
        TxGuard.assertNoTransaction();
        try {
            broadcast(attempt.signedTx());
            long deadline = System.nanoTime() + receiptWait.toNanos();
            do {
                var result = fromReceipt(attempt);
                if (result != null) {
                    return result;
                }
                Thread.sleep(100);
            } while (System.nanoTime() < deadline);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException | RuntimeException e) {
            log.warn("Transfer outcome unknown for attempt {}: {}", attempt.id(), e.toString());
        }
        return RailResult.unknown();
    }

    @Override
    public RailResult lookup(Attempt attempt) {
        TxGuard.assertNoTransaction();
        try {
            var result = fromReceipt(attempt);
            if (result != null) {
                return result;
            }
            broadcast(attempt.signedTx()); // same bytes, same hash: cannot send twice
        } catch (IOException | RuntimeException e) {
            log.warn("Transfer lookup failed for attempt {}: {}", attempt.id(), e.toString());
        }
        return RailResult.unknown();
    }

    @Override
    public Observation inspect(Attempt attempt) {
        TxGuard.assertNoTransaction();
        if (attempt.txHash() == null) {
            return Observation.of(Observation.Kind.ABSENT);
        }
        try {
            var found = web3.ethGetTransactionReceipt(attempt.txHash()).send().getTransactionReceipt();
            if (found.isEmpty()) {
                return Observation.of(Observation.Kind.ABSENT);
            }
            if (!found.get().isStatusOK()) {
                return Observation.of(Observation.Kind.FAILED);
            }
            BigInteger units = found.get().getLogs().stream().filter(this::isOurTransfer)
                    .map(log -> Numeric.toBigInt(log.getData())).reduce(BigInteger.ZERO, BigInteger::add);
            return new Observation(Observation.Kind.SUCCEEDED, cents(units));
        } catch (IOException | RuntimeException e) {
            return Observation.of(Observation.Kind.UNREACHABLE);
        }
    }

    public record Transfer(String txHash, BigInteger units) {}

    /** Every token transfer sent from the hot wallet in blocks stamped within [start, end). */
    public List<Transfer> transfersFrom(java.time.Instant start, java.time.Instant end) throws IOException {
        TxGuard.assertNoTransaction();
        long from = firstBlockAtOrAfter(start);
        long to = firstBlockAtOrAfter(end) - 1;
        var transfers = new java.util.ArrayList<Transfer>();
        for (long chunk = from; chunk <= to; chunk += 5_000) {
            var filter = new org.web3j.protocol.core.methods.request.EthFilter(
                    new org.web3j.protocol.core.DefaultBlockParameterNumber(chunk),
                    new org.web3j.protocol.core.DefaultBlockParameterNumber(Math.min(to, chunk + 4_999)), token());
            filter.addSingleTopic(TRANSFER_TOPIC);
            filter.addSingleTopic(padded(wallet.getAddress()));
            for (var result : web3.ethGetLogs(filter).send().getLogs()) {
                var log = (org.web3j.protocol.core.methods.response.Log) result.get();
                transfers.add(new Transfer(log.getTransactionHash(), Numeric.toBigInt(log.getData())));
            }
        }
        return transfers;
    }

    /** Binary search on block timestamps. Returns head + 1 if every block is older. */
    private long firstBlockAtOrAfter(java.time.Instant time) throws IOException {
        long low = 0;
        long high = web3.ethBlockNumber().send().getBlockNumber().longValueExact() + 1;
        while (low < high) {
            long middle = (low + high) >>> 1;
            long stamp = web3.ethGetBlockByNumber(new org.web3j.protocol.core.DefaultBlockParameterNumber(middle),
                    false).send().getBlock().getTimestamp().longValueExact();
            if (stamp < time.getEpochSecond()) {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        return low;
    }

    private boolean isOurTransfer(org.web3j.protocol.core.methods.response.Log log) {
        return log.getAddress().equalsIgnoreCase(token()) && log.getTopics().size() == 3
                && log.getTopics().get(0).equalsIgnoreCase(TRANSFER_TOPIC)
                && log.getTopics().get(1).equalsIgnoreCase(padded(wallet.getAddress()));
    }

    private static String padded(String address) {
        return "0x" + "0".repeat(24) + Numeric.cleanHexPrefix(address).toLowerCase();
    }

    /** Token units to cents; -1 if the amount is not a whole number of cents. */
    public static long cents(BigInteger units) {
        var parts = units.divideAndRemainder(UNITS_PER_CENT);
        return parts[1].signum() == 0 ? parts[0].longValueExact() : -1;
    }

    /** Null while there is no receipt with enough confirmations. */
    private RailResult fromReceipt(Attempt attempt) throws IOException {
        var found = web3.ethGetTransactionReceipt(attempt.txHash()).send().getTransactionReceipt();
        if (found.isEmpty()) {
            return null;
        }
        TransactionReceipt receipt = found.get();
        BigInteger head = web3.ethBlockNumber().send().getBlockNumber();
        if (head.subtract(receipt.getBlockNumber()).intValue() + 1 < confirmations) {
            return null;
        }
        if (receipt.isStatusOK()) {
            return RailResult.succeeded(attempt.txHash());
        }
        // A reverted transfer moved nothing. Only the reason differs.
        return RailResult.failed(balance(wallet.getAddress()).compareTo(units(attempt)) < 0
                ? "INSUFFICIENT_LIQUIDITY" : "ONCHAIN_REVERT");
    }

    /** A rejection such as "already known" is not an answer about the outcome; the receipt is. */
    private void broadcast(String signedTx) throws IOException {
        var response = web3.ethSendRawTransaction(signedTx).send();
        if (response.hasError()) {
            log.debug("Broadcast: {}", response.getError().getMessage());
        }
    }

    public BigInteger balance(String address) throws IOException {
        var function = new Function("balanceOf", List.of(new Address(address)),
                List.of(new TypeReference<Uint256>() {}));
        var response = web3.ethCall(Transaction.createEthCallTransaction(address, token(),
                FunctionEncoder.encode(function)), DefaultBlockParameterName.LATEST).send();
        return (BigInteger) FunctionReturnDecoder.decode(response.getValue(), function.getOutputParameters())
                .getFirst().getValue();
    }

    /**
     * Deploys the test token on first use (local chain only) and seeds the nonce counter. The token is the
     * wallet's transaction number 0, so its address is predictable and a restart finds it again.
     */
    private String token() {
        String known = token;
        return known != null ? known : setUp();
    }

    private synchronized String setUp() {
        if (token != null) {
            return token;
        }
        String address = configuredToken;
        if (address.isBlank()) {
            address = ContractUtils.generateContractAddress(wallet.getAddress(), BigInteger.ZERO);
            if (code(address).equals("0x")) {
                deploy(address);
            }
        }
        long next = rpc(() -> web3.ethGetTransactionCount(wallet.getAddress(), DefaultBlockParameterName.PENDING)
                .send().getTransactionCount()).longValueExact();
        db.sql("INSERT INTO wallet_nonces (wallet_address, next_nonce) VALUES (?, ?) ON CONFLICT DO NOTHING")
                .params(wallet.getAddress(), next).update();
        token = address;
        return address;
    }

    private void deploy(String address) {
        try {
            String bytecode = new ClassPathResource("contracts/TestUSD.bin")
                    .getContentAsString(java.nio.charset.StandardCharsets.UTF_8).trim();
            broadcast(sign(RawTransaction.createContractTransaction(BigInteger.ZERO, gasPrice(), DEPLOY_GAS,
                    BigInteger.ZERO, bytecode)));
            for (int i = 0; i < 100 && code(address).equals("0x"); i++) {
                Thread.sleep(100);
            }
        } catch (IOException e) {
            throw new IllegalStateException("Token deployment failed", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (code(address).equals("0x")) {
            throw new IllegalStateException("Token was not deployed at " + address);
        }
    }

    /**
     * Twice the current base fee plus a fixed tip. Not eth_gasPrice: that suggestion includes the tips we paid
     * ourselves, so scaling it up compounds until the wallet cannot afford a transaction, which then blocks
     * every later nonce. Above the cap nothing is signed and the attempt stays PENDING.
     */
    private BigInteger gasPrice() {
        BigInteger baseFee = rpc(() -> web3.ethGetBlockByNumber(DefaultBlockParameterName.LATEST, false)
                .send().getBlock().getBaseFeePerGas());
        BigInteger price = baseFee.multiply(BigInteger.TWO).add(PRIORITY_FEE);
        if (price.compareTo(MAX_GAS_PRICE) > 0) {
            throw new IllegalStateException("Gas price " + price + " wei is above the cap");
        }
        return price;
    }

    private String code(String address) {
        return rpc(() -> web3.ethGetCode(address, DefaultBlockParameterName.LATEST).send().getCode());
    }

    private String sign(RawTransaction transaction) {
        return Numeric.toHexString(TransactionEncoder.signMessage(transaction, chainId, wallet));
    }

    private static BigInteger units(Attempt attempt) {
        return BigInteger.valueOf(attempt.amountMinor()).multiply(UNITS_PER_CENT);
    }

    private interface Rpc<T> {
        T call() throws IOException;
    }

    private static <T> T rpc(Rpc<T> call) {
        try {
            return call.call();
        } catch (IOException e) {
            throw new IllegalStateException("Chain RPC failed", e);
        }
    }
}
