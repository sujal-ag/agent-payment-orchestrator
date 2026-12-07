package dev.mockprocessor;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** Simulated card processor: idempotent charges, signed webhooks and fault injection. State is in memory. */
@SpringBootApplication
public class MockProcessorApplication {
    public static void main(String[] args) {
        SpringApplication.run(MockProcessorApplication.class, args);
    }
}
