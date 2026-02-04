package org.example.kafkaspringcloudstream.handlers;

import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.KStream;
import org.example.kafkaspringcloudstream.events.PageEvent;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

import java.util.Date;
import java.util.Random;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

@Component
public class PageEventHandler {
    @Bean
    public Consumer<PageEvent> pageEventConsumer() {
        return pageEvent -> {
            System.out.println("*****************************");
            System.out.println(pageEvent);
            System.out.println("*****************************");

        };
    }

    @Bean
    public Supplier<PageEvent> pageEventSupplier() {
        return () -> {
            return new PageEvent(
                    Math.random() > 0.5 ? "P1" : "P2",
                    Math.random() > 0.5 ? "U1" : "U2",
                    new Date(),
                    10 + new Random().nextInt(10000));
        };
    }

    @Bean
    public Function<KStream<String ,PageEvent>, KStream<String ,Long>> KStreamFunction() {
        return (input)->{
            return input.filter((k,v)->v.duration()>100)
                    .map((k,v)->new KeyValue<>(v.name(),v.duration()));
        };
    }
}
