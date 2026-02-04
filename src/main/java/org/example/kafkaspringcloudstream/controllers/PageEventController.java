package org.example.kafkaspringcloudstream.controllers;

import lombok.RequiredArgsConstructor;
import org.example.kafkaspringcloudstream.events.PageEvent;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Date;
import java.util.Random;

@RestController("event")
@RequiredArgsConstructor
public class PageEventController {
    private final StreamBridge streamBridge;

    @GetMapping("/publish")
    ResponseEntity<PageEvent> getPageEvent(String name, String topic) {
        PageEvent pageEvent = new PageEvent(name, Math.random() > 0.5 ? "U1" : "U2", new Date(), 10 + new Random().nextInt(10000));
        streamBridge.send(topic, pageEvent);
        return ResponseEntity.ok(pageEvent);
    }
}
