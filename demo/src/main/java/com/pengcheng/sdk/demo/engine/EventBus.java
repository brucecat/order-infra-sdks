package com.pengcheng.sdk.demo.engine;

import com.pengcheng.sdk.demo.model.DemoEvent;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 进程内事件总线：保存最近事件供前端首屏拉取，并向所有 SSE 订阅者广播。
 * 演示用途，非分布式消息队列。
 */
@Component
public class EventBus {

    private static final int HISTORY_LIMIT = 200;

    private final AtomicLong sequence = new AtomicLong(0);
    private final Deque<DemoEvent> history = new ArrayDeque<>();
    private final List<SseEmitter> emitters = new CopyOnWriteArrayList<>();

    public synchronized DemoEvent publish(String sdk, String type, String level, String title, String detail) {
        DemoEvent event = new DemoEvent(
                sequence.incrementAndGet(), sdk, type, level, title, detail, System.currentTimeMillis());
        history.addLast(event);
        while (history.size() > HISTORY_LIMIT) {
            history.removeFirst();
        }
        for (SseEmitter emitter : new ArrayList<>(emitters)) {
            try {
                emitter.send(SseEmitter.event().name("demo-event").data(event));
            } catch (IOException | IllegalStateException e) {
                emitters.remove(emitter);
            }
        }
        return event;
    }

    public synchronized List<DemoEvent> history() {
        return new ArrayList<>(history);
    }

    public long lastEventId() {
        return sequence.get();
    }

    public SseEmitter subscribe() {
        SseEmitter emitter = new SseEmitter(0L); // 不过期
        emitters.add(emitter);
        emitter.onCompletion(() -> emitters.remove(emitter));
        emitter.onTimeout(() -> emitters.remove(emitter));
        emitter.onError(e -> emitters.remove(emitter));
        try {
            emitter.send(SseEmitter.event().name("connected").data("ok"));
        } catch (IOException e) {
            emitters.remove(emitter);
        }
        return emitter;
    }
}
