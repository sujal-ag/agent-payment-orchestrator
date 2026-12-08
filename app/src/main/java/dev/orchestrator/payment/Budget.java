package dev.orchestrator.payment;

public record Budget(long limitMinor, long spentMinor, long reservedMinor, long availableMinor) {}
