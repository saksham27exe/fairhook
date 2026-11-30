package io.fairhook;

import io.fairhook.config.FairhookProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(FairhookProperties.class)
public class FairhookApplication {

    public static void main(String[] args) {
        SpringApplication.run(FairhookApplication.class, args);
    }
}
