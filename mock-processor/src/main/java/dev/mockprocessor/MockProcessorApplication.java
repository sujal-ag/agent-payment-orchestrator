package dev.mockprocessor;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** Simulated card processor. Charge endpoints and fault injection arrive in Phase 1 step 3. */
@SpringBootApplication
public class MockProcessorApplication {
    public static void main(String[] args) {
        SpringApplication.run(MockProcessorApplication.class, args);
    }
}
