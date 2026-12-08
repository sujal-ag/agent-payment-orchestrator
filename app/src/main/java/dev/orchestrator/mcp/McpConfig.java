package dev.orchestrator.mcp;

import dev.orchestrator.api.AgentAuth;
import dev.orchestrator.common.ApiException;
import dev.orchestrator.payment.Orchestrator;
import dev.orchestrator.payment.PaymentService;
import dev.orchestrator.rail.RailName;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.modelcontextprotocol.common.McpTransportContext;
import io.modelcontextprotocol.json.jackson2.JacksonMcpJsonMapper;
import io.modelcontextprotocol.server.McpServer;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.server.McpSyncServer;
import io.modelcontextprotocol.server.transport.HttpServletStreamableServerTransportProvider;
import io.modelcontextprotocol.spec.McpSchema;
import java.util.Map;
import java.util.UUID;
import java.util.function.BiFunction;
import org.slf4j.LoggerFactory;
import org.springframework.boot.web.servlet.ServletRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** MCP over streamable HTTP at /mcp. A thin adapter: all rules live in the service layer. */
@Configuration
public class McpConfig {
    private final Orchestrator orchestrator;
    private final PaymentService payments;
    private final AgentAuth auth;
    private final ObjectMapper json;

    McpConfig(Orchestrator orchestrator, PaymentService payments, AgentAuth auth, ObjectMapper json) {
        this.orchestrator = orchestrator;
        this.payments = payments;
        this.auth = auth;
        this.json = json;
    }

    @Bean
    HttpServletStreamableServerTransportProvider mcpTransport() {
        return HttpServletStreamableServerTransportProvider.builder()
                .jsonMapper(new JacksonMcpJsonMapper(new ObjectMapper()))
                .mcpEndpoint("/mcp")
                .contextExtractor(request -> {
                    String header = request.getHeader("Authorization");
                    return McpTransportContext.create(Map.of("authorization", header == null ? "" : header));
                })
                .build();
    }

    @Bean
    ServletRegistrationBean<HttpServletStreamableServerTransportProvider> mcpServlet(
            HttpServletStreamableServerTransportProvider transport) {
        var registration = new ServletRegistrationBean<>(transport, "/mcp");
        registration.setAsyncSupported(true);
        return registration;
    }

    @Bean(destroyMethod = "close")
    McpSyncServer mcpServer(HttpServletStreamableServerTransportProvider transport) {
        return McpServer.sync(transport)
                .jsonMapper(new JacksonMcpJsonMapper(new ObjectMapper()))
                .serverInfo("agent-payment-orchestrator", "0.1.0")
                .capabilities(McpSchema.ServerCapabilities.builder().tools(false).build())
                .tools(createPayment(), getPayment(), getBudget())
                .build();
    }

    private SyncToolSpecification createPayment() {
        return tool("create_payment", """
                Pay a merchant in USD. amount_minor is a whole number of cents. Choose a new idempotency_key for \
                each new payment. If you retry because of an error or timeout, REUSE the same idempotency_key: \
                a new key can pay twice. A status of PROCESSING means the outcome is not known yet; check it \
                with get_payment instead of paying again.""", """
                {"type":"object","properties":{
                   "merchant_id":{"type":"string","format":"uuid"},
                   "amount_minor":{"type":"integer","minimum":1},
                   "idempotency_key":{"type":"string","minLength":1,"maxLength":200},
                   "preferred_rail":{"type":"string","enum":["CARD","STABLECOIN"]}},
                 "required":["merchant_id","amount_minor","idempotency_key"]}""",
                (agent, args) -> {
                    Object amount = args.get("amount_minor");
                    if (!(amount instanceof Integer || amount instanceof Long)) {
                        throw new IllegalArgumentException("amount_minor must be a whole number of cents");
                    }
                    String rail = (String) args.get("preferred_rail");
                    var payment = orchestrator.pay(agent, UUID.fromString((String) args.get("merchant_id")),
                            ((Number) amount).longValue(), (String) args.get("idempotency_key"),
                            rail == null ? null : RailName.valueOf(rail)).payment();
                    return Map.of("payment_id", payment.id(), "status", payment.status());
                });
    }

    private SyncToolSpecification getPayment() {
        return tool("get_payment", "Status, rail and attempts of one of your payments.", """
                {"type":"object","properties":{"payment_id":{"type":"string","format":"uuid"}},
                 "required":["payment_id"]}""",
                (agent, args) -> payments.get(agent, UUID.fromString((String) args.get("payment_id"))));
    }

    private SyncToolSpecification getBudget() {
        return tool("get_budget", "Your budget in cents: limit, spent, reserved and available.",
                "{\"type\":\"object\",\"properties\":{}}",
                (agent, args) -> payments.budget(agent));
    }

    private SyncToolSpecification tool(String name, String description, String schema,
            BiFunction<UUID, Map<String, Object>, Object> action) {
        var definition = McpSchema.Tool.builder().name(name).description(description)
                .inputSchema(new JacksonMcpJsonMapper(new ObjectMapper()), schema).build();
        return SyncToolSpecification.builder().tool(definition).callHandler((exchange, request) -> {
            try {
                UUID agent = auth.agentId((String) exchange.transportContext().get("authorization"));
                return result(action.apply(agent, request.arguments()), false);
            } catch (ApiException e) {
                return result(Map.of("code", e.code(), "message", e.getMessage()), true);
            } catch (IllegalArgumentException e) {
                return result(Map.of("code", "INVALID_ARGUMENT", "message", String.valueOf(e.getMessage())), true);
            } catch (RuntimeException e) {
                LoggerFactory.getLogger(McpConfig.class).error("Tool {} failed", name, e);
                return result(Map.of("code", "INTERNAL_ERROR",
                        "message", "Retry with the same idempotency_key"), true);
            }
        }).build();
    }

    private McpSchema.CallToolResult result(Object value, boolean error) {
        try {
            return McpSchema.CallToolResult.builder()
                    .addTextContent(json.writeValueAsString(value)).isError(error).build();
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }
}
