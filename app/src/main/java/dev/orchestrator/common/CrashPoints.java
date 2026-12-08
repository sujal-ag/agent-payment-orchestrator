package dev.orchestrator.common;

import java.util.function.Consumer;
import org.springframework.stereotype.Component;

/** Does nothing in production. Tests set the hook to throw, which simulates dying at that moment. */
@Component
public class CrashPoints {
    private volatile Consumer<String> hook = point -> {};

    public void set(Consumer<String> hook) { this.hook = hook; }
    public void at(String point) { hook.accept(point); }
}
