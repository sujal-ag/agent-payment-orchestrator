// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import {ERC20} from "@openzeppelin/contracts/token/ERC20/ERC20.sol";

/// Test stablecoin for the local chain. 6 decimals, like USDC. The whole supply goes to the deployer.
contract TestUSD is ERC20 {
    constructor() ERC20("Test USD", "TUSD") {
        _mint(msg.sender, 1_000_000_000 * 1e6);
    }

    function decimals() public pure override returns (uint8) {
        return 6;
    }
}
