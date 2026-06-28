package com.training;

import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.StreamsBuilderFactoryBeanConfigurer;

@SpringBootApplication
public class KafkaApplication {

	public static void main(String[] args) {

		SpringApplication.run(KafkaApplication.class, args);


	}

	@Bean
	ApplicationRunner runner() {
		return args -> System.out.println("Application Started");
	}

	@Bean
	public StreamsBuilderFactoryBeanConfigurer streamsConfigurer() {
		return factoryBean -> factoryBean.setStreamsUncaughtExceptionHandler(exception -> {
			System.err.println("💥 CRITICAL KAFKA STREAM RUNTIME ERROR: " + exception.getMessage());
			exception.printStackTrace(); // ◄ This forces the exact error stack trace to print!
			return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.REPLACE_THREAD;
		});
	}

}


