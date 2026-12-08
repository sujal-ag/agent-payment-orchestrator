package dev.orchestrator.rail;

/** What a rail knows about an attempt. UNKNOWN means "may or may not have moved money". */
public record RailResult(Status status, String failureCode, String reference) {
    public enum Status { SUCCEEDED, FAILED_DEFINITE, UNKNOWN }

    static RailResult succeeded(String reference) { return new RailResult(Status.SUCCEEDED, null, reference); }
    static RailResult failed(String code) { return new RailResult(Status.FAILED_DEFINITE, code, null); }
    static RailResult unknown() { return new RailResult(Status.UNKNOWN, null, null); }
}
