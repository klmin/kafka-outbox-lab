# 컨슈머 흐름: Kafka 에서 DB 반영까지 (미리 보기)

프로듀서([01-producer.md](01-producer.md))가 at-least-once 로 보내면 **같은 이벤트가 두 번 이상 올 수 있다**.
컨슈머는 그걸 받아서 **업무에는 한 번만 반영**하고, 처리할 수 없는 메시지가 파티션을 막지 않게 해야 한다.
아직 직접 확인하지 않은 부분은 `→ 확인 필요` 로 표시했다. 케이스 01, 02, 06, 07, 08, 09 에서 검증하며 고친다.

> **한 줄 요약**
> poll → TX { 처리 이력 INSERT(중복이면 건너뜀) + 업무 반영 } 커밋 → 리스너 정상 반환 → 오프셋 커밋.
> 일시 오류는 재시도, 영구 오류는 DLT. 순서가 중요하면 버전으로 오래된 이벤트를 무시한다.

---

## 1. 프로듀서와 나란히 보기

| | 프로듀서(relay) | 컨슈머 |
|---|---|---|
| 보장 | 유실 없음, 중복 가능 | 같은 메시지가 다시 올 수 있음 |
| "어디까지 했나" 기록 | 아웃박스 `status`, `next_retry_at` | **오프셋 커밋** (`__consumer_offsets`) |
| 다시 하는 이유 | ack 후 SENT 기록 전에 죽음 | 처리 후 오프셋 커밋 전에 죽음, 리밸런싱 |
| 중복 대응 | 못 함 (구분 불가) | **멱등 처리** (처리 이력 / 업무 키) |
| 계속 실패하면 | 아웃박스 `FAILED` | **DLT** (`<토픽>-dlt`) |
| 핵심 원칙 | 전송 중에 DB TX 를 잡지 않는다 | **처리 이력과 업무 반영을 같은 DB TX 로** |

---

## 2. 컨슈머 스레드 구조

```
[컨슈머 스레드 1개] (Spring 리스너 컨테이너, KafkaConsumer 는 스레드 안전하지 않아 스레드 하나가 전담)
  반복:
    ① poll() → 레코드 최대 max.poll.records(기본 500)개
    ② 레코드마다 @KafkaListener 메서드 호출   ← 내 코드가 이 스레드에서 돈다
    ③ 정상 반환하면 오프셋 커밋 (ack-mode: record → 레코드마다)
    ④ ①로
```

- 이벤트 루프와 같은 성질: **리스너가 오래 걸리면 이 스레드가 맡은 파티션 전체가 멈춘다.**
- `max.poll.interval.ms`(기본 5분) 안에 다음 `poll()` 을 못 하면 그룹에서 쫓겨나 **리밸런싱** → 커밋 안 된 메시지를 다른 컨슈머가 다시 처리(중복). → 케이스 09
- heartbeat 는 별도 백그라운드 스레드가 보낸다(`session.timeout.ms`, 기본 45초). "살아는 있는데 처리가 느린" 경우를 잡는 게 `max.poll.interval.ms`.
- 병렬도는 `concurrency`(컨슈머 스레드 수)로 올린다. **파티션 수보다 많으면 남는 스레드는 논다.**

---

## 3. 오프셋 커밋과 전달 보장

| 커밋 시점 | 결과 | |
|---|---|---|
| 처리 **전** | 처리 중 죽으면 **유실** (at-most-once) | → 케이스 02 |
| 처리 **후** | 처리 후 커밋 전에 죽으면 **중복** (at-least-once) | → 케이스 01 |

- 이 저장소: `enable-auto-commit: false`, `ack-mode: record` → 리스너가 정상 반환하면 그 레코드 오프셋을 커밋.
- 자동 커밋(`enable.auto.commit=true`)은 주기적으로 "poll 해 간 위치"를 커밋한다 → 처리 전에 커밋될 수 있어 유실 가능.
- **DB 커밋과 오프셋 커밋은 한 트랜잭션으로 못 묶는다.** 그래서 처리 후 커밋해도 중복은 남고, 멱등 처리가 필요하다.

---

## 4. 멱등 처리: 처리 이력 테이블

```sql
CREATE TABLE processed_message (
    consumer_group VARCHAR(100) NOT NULL,   -- 같은 이벤트를 여러 핸들러가 각자 처리할 수 있으니 함께 키로
    event_id       UUID         NOT NULL,   -- 프로듀서가 헤더로 보낸 outbox.event_id
    processed_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, event_id)
);
```

```java
@KafkaListener(topics = "order-events")
public void onMessage(ConsumerRecord<String, String> record) {
    UUID eventId = UUID.fromString(header(record, "eventId"));
    handler.handle(eventId, header(record, "eventType"), record.value());
    // 정상 반환 → 컨테이너가 오프셋 커밋
}

@Transactional
public void handle(UUID eventId, String type, String payload) {
    int inserted = jdbc.update("""
        INSERT INTO processed_message (consumer_group, event_id) VALUES (?, ?)
        ON CONFLICT DO NOTHING
        """, GROUP, eventId);
    if (inserted == 0) return;            // 이미 처리한 이벤트 → 건너뜀 (오프셋은 커밋됨)

    // 업무 반영 (같은 TX)
}
```

### 장애 시나리오

| 죽는 시점 | DB | 오프셋 | 다시 오면 |
|---|---|---|---|
| DB 커밋 전 | 이력·업무 모두 롤백 | 커밋 안 됨 | 처음 처리처럼 정상 처리 |
| **DB 커밋 후, 오프셋 커밋 전** | 이력·업무 반영됨 | 커밋 안 됨 | 이력이 있어 **건너뜀** ← 멱등이 막는 지점 |
| 오프셋 커밋 후 | 반영됨 | 커밋됨 | 안 옴 (단, 프로듀서 중복이면 옴 → 건너뜀) |

- **이력과 업무가 다른 TX 면 소용없다.** 업무 커밋 후 이력 기록 전에 죽으면 다시 처리한다.
- "다시 받는 것" 자체는 막을 수 없다. **받지만 효과를 다시 적용하지 않는 것**이 멱등.
- `processed_message` 는 토픽 보존 기간 + 프로듀서 최대 재전송 기간보다 길게 두고 배치로 지운다.

### 업무 키로 멱등 (이력 테이블 없이)

| 방법 | 예 |
|---|---|
| 유니크 제약 | `payment(order_id UNIQUE)` → 두 번째 INSERT 는 충돌 |
| 조건부 상태 전이 | `UPDATE orders SET status='PAID' WHERE id=? AND status='CREATED'` → 두 번째는 0행 |
| upsert | `INSERT ... ON CONFLICT (id) DO UPDATE` (결과가 같으면 몇 번 해도 같음) |

자연스러운 업무 키가 있으면 이쪽이 더 단순하다. 없으면 `event_id` 이력.

### DB 밖 부수효과 (메일, 외부 API)

DB TX 에 못 넣는다. 외부 API 에 **멱등 키(event_id)** 를 넘기거나(결제 API 들이 지원), "보냄" 기록을 먼저 남기고 보내는 식으로 설계 → 확인 필요.

---

## 5. 순서: 버전으로 오래된 이벤트 무시

프로듀서 relay 재시도로 `OrderPaid` 와 `OrderCancelled` 순서가 뒤집힐 수 있다([01-producer.md §11](01-producer.md#11-순서)).

```sql
UPDATE order_view
SET status = :status, version = :version
WHERE order_id = :id AND version < :version;   -- 더 새 버전을 이미 반영했으면 0행 → 무시
```

- 이벤트에 aggregate 버전(또는 시퀀스)을 싣는 건 **프로듀서 쪽 설계**, 비교는 컨슈머.
- "상태를 통째로 싣는 이벤트"(state-carried)면 최신 버전만 반영하면 되니 순서 문제가 거의 사라진다. "변경분만 싣는 이벤트"면 빠진 버전을 기다려야 할 수도 있다 → 확인 필요.
- 컨슈머를 파티션보다 잘게 병렬화(레코드 단위 스레드 풀)하면 같은 키 순서가 깨진다. → 케이스 08

---

## 6. 실패 처리: 재시도와 DLT

```
리스너 예외
  ├─ 재시도할 오류 (DB 일시 장애, 타임아웃, 락 경합)
  │     → 백오프 후 같은 레코드 다시 처리 (그동안 그 파티션은 멈춤)
  │     → 횟수 소진 → DLT
  └─ 재시도 소용없는 오류 (역직렬화 실패, 필수값 없음, 잘못된 데이터)
        → 바로 DLT
DLT 로 보낸 뒤 → 원래 레코드 오프셋 커밋 → 다음 메시지 진행 (파티션이 막히지 않음)
```

```java
@Bean
DefaultErrorHandler errorHandler(KafkaTemplate<Object, Object> template) {
    var recoverer = new DeadLetterPublishingRecoverer(template);   // 기본: <원래토픽>-dlt, 같은 파티션 번호
    var backOff = new ExponentialBackOffWithMaxRetries(3);
    backOff.setInitialInterval(1_000);
    backOff.setMultiplier(2.0);
    var handler = new DefaultErrorHandler(recoverer, backOff);
    handler.addNotRetryableExceptions(InvalidEventException.class);   // 바로 DLT
    return handler;
}
```

- **기본 `DefaultErrorHandler` 는 10번(즉시) 시도 후 로그만 남기고 넘어간다** → 사실상 유실. DLT recoverer 를 꼭 붙인다. → 확인 필요(케이스 07)
- 역직렬화 실패는 리스너에 오기도 전에 터진다. `ErrorHandlingDeserializer` 로 감싸야 DLT 로 보낼 수 있다. 안 그러면 같은 메시지에서 계속 실패(poison pill).
- DLT 는 기본으로 **원래와 같은 파티션 번호**로 보낸다 → DLT 토픽 파티션 수 ≥ 원래 토픽. → 확인 필요
- 블로킹 재시도의 총 백오프 시간이 길면 `max.poll.interval.ms` 와 부딪힐 수 있다 → 확인 필요.

### 블로킹 vs 논블로킹 재시도

| | 블로킹 (`DefaultErrorHandler`) | 논블로킹 (`@RetryableTopic`) |
|---|---|---|
| 방식 | 같은 자리에서 백오프 후 재시도 | `-retry-1000`, `-retry-2000` 같은 재시도 토픽으로 옮기고 다음 메시지 진행 |
| 순서 | **유지** | **깨짐** (실패한 것만 뒤로 빠짐) |
| 파티션 | 재시도 동안 막힘 | 안 막힘 |
| 언제 | 순서가 중요, 재시도가 짧음 | 순서 무관, 재시도가 김 (외부 API 장애 등) |

### DLT 는 쌓기만 하면 의미 없다

- DLT 적재 시 **알림**.
- 원인·원본 헤더(예외 메시지, 원래 토픽/파티션/오프셋)는 recoverer 가 헤더로 붙여 준다 → 확인 필요.
- **재처리 경로**: 원인을 고친 뒤 DLT 메시지를 원래 토픽으로 다시 보내는 도구/관리 API. 컨슈머가 멱등이니 다시 보내도 안전.

---

## 7. 설정 (현재 + 검토할 것)

```yaml
spring:
  kafka:
    consumer:
      group-id: kafka-outbox-lab
      auto-offset-reset: earliest
      enable-auto-commit: false          # 처리 후 커밋 (현재)
      # max-poll-records: 500            # 처리 느리면 줄여서 max.poll.interval.ms 안에 끝나게
      properties:
        # max.poll.interval.ms: 300000
        # spring.deserializer.value.delegate.class: ...  (ErrorHandlingDeserializer 사용 시)
    listener:
      ack-mode: record                   # 리스너 정상 반환 시 레코드별 커밋 (현재)
      # concurrency: 3                   # 파티션 수 이하
```

---

## 8. 내일 물어볼 만한 것 (확인 목록)

- [ ] 리스너가 예외 없이 반환했는데 DB 커밋이 실패하면? (`@Transactional` 경계와 리스너 반환 순서)
- [ ] `ack-mode: record` 와 `batch` 차이, `MANUAL` 은 언제 쓰나
- [ ] 기본 `DefaultErrorHandler` 의 재시도 횟수와 끝난 뒤 동작
- [ ] 재시도 중 그 파티션의 뒤 메시지는? 다른 파티션은?
- [ ] DLT 이름, 파티션, 붙는 헤더
- [ ] 역직렬화 실패를 `ErrorHandlingDeserializer` 없이 두면 어떻게 되나
- [ ] 리밸런싱 때 처리 중이던 레코드는? graceful shutdown 에서 커밋은?
- [ ] `processed_message` 를 언제 지워도 안전한가
- [ ] 컨슈머도 이벤트 루프처럼 "리스너에서 오래 걸리면 안 된다"인데, 무거운 작업은 어떻게 빼나 (빼면 오프셋 커밋은?)
- [ ] Kafka 트랜잭션(read-process-write)이 DB 를 못 묶는다는 걸 코드로 보기 → 케이스 12
