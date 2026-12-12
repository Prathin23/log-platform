package lab;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class Clearing {
    public static void main(String[] args) {
        SpringApplication.run(Clearing.class, args);
    }
}
