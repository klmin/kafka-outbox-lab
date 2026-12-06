# 프로듀서 흐름: 아웃박스에서 Kafka 까지

DB 저장과 Kafka 발행을 어떻게 **잃지 않게** 묶는지, relay 가 아웃박스 행을 어떻게 선점하고 보내고 기록하는지 정리한다.
개념 요약은 [concepts.md](../concepts.md) §1·§2, 스레드·Future 이야기는 [03-thread-eventloop-future.md](03-thread-eventloop-future.md).

> **한 줄 요약**
> 비즈니스 + 아웃박스를 한 TX 로 저장 → 짧은 TX 로 리스 선점 → TX 밖에서 `send` + `join` → 짧은 TX 로 결과 기록.
> 그 밖의 예외 상황은 전부 `next_retry_at` 이 알아서 재처리하고, 중복은 컨슈머가 막는다.

---

## 1. 이 문서에서 부르는 이름

| 번호 | 방식 | 핵심 트레이드오프 |
|---|---|---|
| **1번** | 아웃박스 + 폴링 | 가장 단순. **폴링 주기만큼 지연** |
| **2번** | 아웃박스 + AFTER_COMMIT 즉시 발행 + 폴링 | 지연 거의 없음. 즉시 발행과 폴링이 겹치지 않게 해야 함, 코드가 늘어남. 폴링은 실패한 것만 줍는 안전망 |
| **3번** | 아웃박스 + CDC(Debezium) | 지연 짧고 앱에 발행 코드가 없음. **Kafka Connect/Debezium 운영 부담** |

- 셋 다 **at-least-once** 다. 어느 것을 골라도 **컨슈머 멱등 처리는 필수**.
- 3번도 대부분 "아웃박스 + CDC" 다. 도메인 테이블(`orders`)을 바로 CDC 하면 테이블 구조가 곧 이벤트 스키마가 되어 내부가 밖으로 샌다. 그건 검색 인덱스, DW 적재 같은 데이터 동기화용.
- Chris Richardson(《Microservices Patterns》, microservices.io) 용어로 1·2번은 **Polling Publisher**, 3번은 **Transaction Log Tailing**.
- 처음에는 1번, 지연이 문제면 2번, 트래픽이 크고 Kafka Connect 운영 역량이 있으면 3번.

### 그 밖의 방식 (참고)

| 방식 | 평가 |
|---|---|
| 직접 발행(dual write): TX 안이나 AFTER_COMMIT 에서 `send()` 만 | 커밋 후 발행 전에 죽으면 **유실**. 알림·로그처럼 잃어도 되는 것만 |
| BEFORE_COMMIT / TX 안에서 발행 | 롤백되면 **없는 데이터의 이벤트**가 나간다. 쓰면 안 됨 |
| Event-first (Listen to yourself) | Kafka 에 먼저 쓰고 내 서비스도 컨슘해서 DB 반영. dual write 가 없지만 read-your-writes 문제 |
| Event Sourcing | 이벤트가 원본. 아키텍처 전체가 바뀜 |
| XA/2PC | **Kafka 는 XA 를 지원하지 않는다** |
| `ChainedKafkaTransactionManager` (best-effort 1PC) | 두 커밋 사이 장애 시 불일치. deprecated |
| Kafka 트랜잭션(EOS) | **Kafka → Kafka** 만 묶는다. DB 는 못 묶는다 |
| Spring Modulith Event Publication Registry | 2번을 프레임워크가 해 주는 것 |

---

## 2. 전달 보장과 "멱등 프로듀서"의 범위

| 수준 | 의미 | 프로듀서 쪽 |
|---|---|---|
| at-most-once | 유실 가능, 중복 없음 | 보내고 끝 (`acks=0`, 재시도 없음) |
| **at-least-once** | 유실 없음, 중복 가능 | ack 받을 때까지 재시도 |
| exactly-once | 정확히 한 번 | 멱등 프로듀서 + Kafka 트랜잭션. Kafka → Kafka 에서만 |

- at-least-once 는 "ack 를 다 받는다"는 뜻이 아니라 **전달 보장 수준**의 이름. 브로커는 저장했는데 ack 만 유실되면 프로듀서가 다시 보내서 중복이 생긴다.
- `acks=all` 은 별개 설정: **몇 개 레플리카가 저장해야 ack 를 줄지**(내구성).
- **멱등 프로듀서**(`enable.idempotence=true`, 3.0 부터 기본)는 **`send()` 한 번 안의 내부 재시도**를 몇 번 하든 브로커에 한 번만 쓰이게 한다(PID + 파티션별 시퀀스 번호).
- relay 가 같은 행으로 **`send()` 를 새로 호출하면** 새 시퀀스 번호 → 브로커 입장에선 새 메시지 → **컨슈머가 걸러야 한다.**

---

## 3. 재시도는 두 층이다. DLT 는 프로듀서와 상관없다

| | Kafka 내부 retry | relay(스케줄러) retry |
|---|---|---|
| 위치 | KafkaProducer 라이브러리 안 | 내 코드 |
| 범위 | `send()` 한 번의 수명 안 | 실패로 끝난 `send()` 를 나중에 다시 호출 |
| 설정 | `retries`(사실상 무한), `delivery.timeout.ms`(기본 120초) | `retry_count`, `next_retry_at` |
| 중복 | 멱등 프로듀서가 막음 | 못 막음 → 컨슈머 몫 |

- 총 시도 = relay 최대 재시도 × (각 `send()` 안의 내부 재시도). 보통 `delivery.timeout.ms` 를 30초쯤으로 줄여 한 번의 시도를 짧게 하고, 긴 재시도는 relay 에 맡긴다.
- **DLT 는 컨슈머 개념**(처리하다 계속 실패한 메시지를 `-dlt` 토픽으로 옮김). 프로듀서 `send()` 실패는 DLT 로 가지 않는다. 브로커에 못 넣는 상황이면 DLT 토픽에도 못 넣는다.
- 프로듀서 쪽의 "dead letter" 는 **아웃박스의 `FAILED` 상태**.

---

## 4. 테이블

```sql
CREATE TABLE outbox (
    id             BIGSERIAL    PRIMARY KEY,
    event_id       UUID         NOT NULL UNIQUE,      -- 헤더로 보냄. 컨슈머 멱등 키
    event_type     VARCHAR(100) NOT NULL,             -- 헤더로 보냄 (OrderPaid 등)
    topic          VARCHAR(200) NOT NULL,             -- 보통 aggregate 단위 (order-events)
    aggregate_id   VARCHAR(100) NOT NULL,             -- Kafka key → 같은 주문은 같은 파티션
    payload        TEXT         NOT NULL,
    status         VARCHAR(20)  NOT NULL DEFAULT 'PENDING',   -- PENDING / SENT / FAILED
    retry_count    INT          NOT NULL DEFAULT 0,   -- send 가 "실패"로 끝난 횟수
    attempt_count  INT          NOT NULL DEFAULT 0,   -- 선점 횟수 (2번 즉시 발행과 폴링 경쟁 판정용)
    next_retry_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),       -- 이 시각 전엔 건드리지 마
    last_error     TEXT,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    sent_at        TIMESTAMPTZ
);
CREATE INDEX idx_outbox_poll ON outbox (status, next_retry_at, id);
```

- 상태는 **`PENDING` / `SENT` / `FAILED` 세 개**. `PROCESSING` 을 두지 않는다(§6 리스 방식).
- 최초 INSERT 는 **`next_retry_at = now()`**. NULL 을 쓰지 않는다. `OR next_retry_at IS NULL` 이 붙으면 쿼리가 지저분해지고 인덱스를 못 탈 수 있다.
  - 2번이면 최초 값을 `now() + 10초`로: 처음 10초는 즉시 발행 몫, 그 안에 SENT 안 되면 폴링이 줍는다.
- **시간은 DB `now()` 하나로 통일**. INSERT 는 앱 시간, 조회는 DB 시간이면 서버 간 시계 차이로 어긋난다.
- `event_id` 가 핵심. 컨슈머가 "같은 이벤트인지" 판단할 키를 보내는 쪽이 만들어 준다.

---

## 5. 전체 흐름

```
[요청 스레드] TX0 { 비즈니스 저장 + outbox INSERT(PENDING) } 커밋 → 사용자에게 응답
                  ↑ 이게 커밋되면 "언젠가 반드시 발행된다"가 보장됨. 유실 걱정은 여기서 끝

[relay]
  TX1 선점   : next_retry_at = now() + 2분 (리스), attempt_count + 1   ← 수 ms, 바로 커밋
  (TX 없음)  : send × N (비동기) → join 으로 결과 모으기
  TX2 결과   : 성공 → SENT
              실패 → retry_count + 1, next_retry_at = now() + 백오프 (한계면 FAILED)
  (기록 못 함): 서버 죽음, TX2 실패 → 아무것도 안 바뀜 → 리스 만료 후 자동 재처리
```

**원칙: Kafka 전송 중에 DB 트랜잭션을 잡고 있지 않는다.** 네트워크 I/O 는 `delivery.timeout.ms` 까지 걸릴 수 있고, 그동안 TX 를 열어 두면 커넥션 풀이 마르고 락이 오래 잡힌다.

1번과 2번의 relay 로직은 같다. 2번은 AFTER_COMMIT 리스너가 **그 1건에 대해 같은 로직을 즉시 한 번** 돌리는 것뿐.

---

## 6. 리스(lease) 방식 선점

lease = 임대. **"이 행은 지금부터 2분간 내가 빌려 간다. 2분 안에 반납(SENT/실패 기록) 안 하면 남들이 다시 가져가도 된다."** AWS SQS 의 visibility timeout 과 같은 원리.

```sql
-- PostgreSQL: 한 문장으로 락 + 업데이트 + 컬럼 조회
UPDATE outbox
SET next_retry_at = now() + interval '2 minutes',
    attempt_count = attempt_count + 1
WHERE id IN (
    SELECT id FROM outbox
    WHERE status = 'PENDING' AND next_retry_at <= now()
    ORDER BY id
    LIMIT 100
    FOR UPDATE SKIP LOCKED          -- 다른 TX 가 락 잡은 행은 기다리지 않고 건너뜀
)
RETURNING id, event_id, event_type, topic, aggregate_id, payload, retry_count;
```

- `FOR UPDATE SKIP LOCKED`: 인스턴스 A·B 가 동시에 돌면 A 는 1~100, B 는 101~200 처럼 **서로 다른 행**을 가져간다. 서로 기다리지 않는다.
- 커밋하면 락은 풀리지만 `next_retry_at` 이 미래라서 `next_retry_at <= now()` 에 안 걸린다. **락은 잠깐, 선점 유지는 시간 값이** 한다.
- `RETURNING` 은 **업데이트된 행(변경 후 값)**을 돌려준다. 재조회 없음.
- MySQL 은 RETURNING 이 없다: 한 TX 안에서 `SELECT ... FOR UPDATE SKIP LOCKED` → 그 결과를 들고 `UPDATE ... WHERE id IN (...)` → 커밋.
- 가져올 컬럼은 전송에 필요한 것: `id`(결과 기록), `event_id`·`event_type`(헤더), `topic`, `aggregate_id`(key), `payload`, `retry_count`.

### `next_retry_at` 하나가 두 역할

| 언제 | 의미 |
|---|---|
| 선점할 때 | 리스 만료 시각 |
| 실패했을 때 | 백오프 후 재시도 시각 |

둘 다 "이 시각 전엔 건드리지 마". 그래서 **`PROCESSING` 상태도, 고아 복구 스케줄러도 필요 없다.**

### 왜 PROCESSING + 고아 복구 대신 리스인가

| 방법 | 내용 | 평가 |
|---|---|---|
| A. `PROCESSING` + 별도 고아 복구 스케줄러 | `PROCESSING` 이고 `locked_at` 5분 지난 행을 `PENDING` 으로 | 동작하지만 스케줄러가 하나 더 |
| B. 선점 쿼리에 합치기 | `(PENDING AND 시간 됨) OR (PROCESSING AND 오래됨)` | 조건이 복잡 |
| **C. 리스** | 상태는 `PENDING` 그대로, 시간만 미룸 | **고아라는 개념이 없다** |

- 리스 시간은 **`send` 최대 소요 시간(`delivery.timeout.ms`)보다 넉넉하게**. 짧으면 아직 보내는 중인 행을 남이 또 잡는다(중복일 뿐 치명적이진 않음). `delivery.timeout.ms=30초`면 리스 45초~2분.

---

## 7. relay 코드 (1번)

```java
@Scheduled(fixedDelay = 500)   // 이전 실행이 끝나야 다음 실행 → 릴레이끼리 겹치지 않음
public void relay() {
    // ① 선점: 짧은 TX (별도 빈의 @Transactional 메서드, 위 SQL)
    List<Outbox> batch = outboxRepository.claim(100);
    if (batch.isEmpty()) return;

    // ② 비동기로 전부 send (프로듀서가 배치로 묶어 보냄)
    List<CompletableFuture<SendResult<String, String>>> futures = batch.stream()
        .map(o -> kafkaTemplate.send(toRecord(o)))   // key=aggregateId, header=eventId·eventType
        .toList();

    // ③ 결과 모으기 (TX 밖)
    List<Long> sent = new ArrayList<>();
    List<Failure> failed = new ArrayList<>();
    for (int i = 0; i < batch.size(); i++) {
        try {
            futures.get(i).join();
            sent.add(batch.get(i).getId());
        } catch (CompletionException e) {
            failed.add(new Failure(batch.get(i), e.getCause()));
        }
    }

    // ④ 결과 기록: 짧은 TX
    outboxRepository.markSent(sent);
    outboxRepository.markFailed(failed);
    // ④ 가 실패해도 괜찮다 → 리스 만료 후 재전송 → 컨슈머 멱등이 흡수
}
```

```sql
-- 성공
UPDATE outbox SET status = 'SENT', sent_at = now() WHERE id = ANY(:ids);

-- 실패 (건별)
UPDATE outbox
SET status        = CASE WHEN retry_count + 1 >= :maxRetry THEN 'FAILED' ELSE 'PENDING' END,
    retry_count   = retry_count + 1,
    next_retry_at = now() + make_interval(secs => least(power(2, retry_count + 1), 300)),  -- 2,4,8.. 최대 5분
    last_error    = :error
WHERE id = :id;
```

- `join()` 에 타임아웃이 없어도 된다. `delivery.timeout.ms` 가 지나면 프로듀서가 Future 를 반드시 예외로 끝낸다.
- `get(30, SECONDS)` 처럼 타임아웃을 주면 **`delivery.timeout.ms` 이상**이어야 한다. 짧으면 앱은 실패로 기록했는데 프로듀서는 계속 재시도하다 나중에 성공 → 중복.
- 인스턴스가 1대이거나 ShedLock 으로 한 대만 돈다면 `SKIP LOCKED` 없이 `SELECT PENDING → send → SENT` 로 시작해도 된다.

### 2번: AFTER_COMMIT 즉시 발행

```java
@Async("outboxExecutor")   // 요청 스레드와 분리. 사용자 응답은 이미 나감
@TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
public void publishNow(OutboxSaved e) {
    // 폴링보다 먼저 선점했을 때만 보낸다 (둘 중 먼저 attempt_count 를 올린 쪽이 이김)
    Optional<Outbox> claimed = outboxRepository.claimById(e.outboxId());
    claimed.ifPresent(o -> sendAndMark(o));   // 위 ②~④ 를 1건으로
}
```

```sql
UPDATE outbox
SET next_retry_at = now() + interval '2 minutes', attempt_count = attempt_count + 1
WHERE id = :id AND status = 'PENDING' AND attempt_count = 0
RETURNING ...;
```

- 리스 방식이라 상태가 계속 `PENDING` 이므로 `status = 'PENDING'` 만으로는 폴링과의 경쟁을 판정하지 못한다. **`attempt_count = 0`** 조건으로 "아직 아무도 안 잡았을 때만"을 건다. 행 UPDATE 는 직렬화되므로 둘 중 하나만 1행을 얻는다.
- 최초 `next_retry_at = now() + 10초` 로 넣어 두면 정상 경로에선 폴링이 아예 안 건드린다.

---

## 8. 장애 시나리오

| 죽는 / 실패하는 시점 | 결과 | 다시 보내는 시점 |
|---|---|---|
| TX0 커밋 전 | 비즈니스도 아웃박스도 롤백. 아무 일 없음 | - |
| 선점 전 | 아무 일 없음 | 다음 폴링 |
| 선점 후, send 전 | 리스만 잡힌 채 멈춤 | **리스 만료 후** |
| send 중 일시 오류 | Kafka 내부 retry | 즉시(ms) |
| send 최종 실패 | `retry_count+1`, 백오프 | **백오프 후** (한계면 FAILED) |
| ack 받았는데 SENT 기록 전 죽음 / TX2 실패 | 브로커엔 있고 DB 는 PENDING | **리스 만료 후 → 중복** |
| SENT 기록 후 | 정상 | - |

- "send 성공, 기록 실패"와 "send 안 됨"은 DB 에서 **똑같이 보인다**. relay 는 구분할 수 없으니 **안전한 쪽(다시 보내기)**을 택한다. 앞의 경우면 컨슈머가 거르고, 뒤의 경우면 유실을 막은 것. 이게 at-least-once 의 본질.
- "ack 후 기록 실패"의 리스 대기는 **사용자 지연이 아니다**. 이미 Kafka 에 들어갔고 컨슈머도 처리했다. 2분 뒤 것은 DB 기록을 맞추려는 중복일 뿐.

---

## 9. ack 를 동기로 받을까 비동기로 받을까

| 방식 | 장점 | 단점 |
|---|---|---|
| 건별 동기 (`send().get()` 반복) | 가장 단순, 순서 확실 | 느림 (100건 = 왕복 100번) |
| **비동기 send, 모아서 `join` (추천)** | 프로듀서가 배치로 보내 빠름. 결과를 한 TX 로 기록. **다음 선점은 이번 배치가 끝나야** → 자연스러운 흐름 제어 | 배치에서 가장 늦은 것까지 스케줄러 스레드가 기다림 |
| 순수 콜백 (`whenComplete` 에서 DB 기록) | 스레드 안 막힘 | 콜백이 **Kafka 네트워크 스레드**에서 돈다 → DB 작업이 앱 전체 전송을 막음. Kafka 가 느려지면 선점만 계속 늘어 리스 만료 중복 |

- 순수 콜백을 쓰려면 `whenCompleteAsync(cb, 전용Executor)`. executor 를 빼면 `ForkJoinPool.commonPool()`(JVM 공용, 작음)을 쓴다.
- 스레드 이야기는 [03-thread-eventloop-future.md](03-thread-eventloop-future.md).

---

## 10. 설정

```yaml
spring:
  kafka:
    producer:
      acks: all
      properties:
        enable.idempotence: true
        delivery.timeout.ms: 30000     # send 1회 상한. 리스(2분)보다 충분히 짧게
  task:
    scheduling:
      pool:
        size: 2                        # 기본 1개면 모든 @Scheduled 가 한 스레드를 공유 → relay 가 막으면 다른 작업도 멈춤
```

`delivery.timeout.ms` 는 `linger.ms + request.timeout.ms`(기본 30초) 이상이어야 한다. 30초로 줄이면 `request.timeout.ms` 도 함께 낮춰야 할 수 있다 → 케이스에서 확인.

---

## 11. 순서

- Kafka 는 **같은 파티션 안**에서 들어온 순서만 보장한다. relay 가 넣는 순서를 뒤집으면 Kafka 도 어쩔 수 없다.
- 순서가 문제 되는 건 **같은 대상의 서로 다른 이벤트**. 같은 이벤트의 중복은 어차피 하나만 처리되니 순서와 무관.

```
주문 #1: OrderCreated(id=10) → OrderPaid(id=11) → OrderCancelled(id=12)
11 이 실패해서 백오프로 밀리고 12 가 먼저 SENT → 컨슈머는 Created → Cancelled → Paid
```

- 같은 대상에 여러 이벤트 보내는 건 아주 흔하다(주문 생명주기).
- 설계
  - **토픽은 aggregate 단위**(`order-events`), **key 는 aggregate id**, 이벤트 종류는 `event_type` 헤더. 토픽을 이벤트별로 나누면 토픽끼리는 순서 보장이 없다.
  - 이벤트에 **aggregate 버전**을 싣고, 컨슈머가 "현재보다 낮은 버전은 무시". relay 에서 순서를 완벽히 지키는 것보다 훨씬 단순하다.
  - relay 에서 지키려면: 같은 `aggregate_id` 에 실패 건이 있으면 뒤 이벤트를 보류.
- 서로 독립적인 이벤트(알림 여러 개)면 신경 안 써도 된다.

---

## 12. 성공 후에는

| 방식 | 비고 |
|---|---|
| **SENT 기록 + 주기적 삭제 (가장 흔함)** | 7일 지난 SENT 를 배치로 지움. 이력이 남아 디버깅 쉬움 |
| 성공 즉시 DELETE | 테이블 작음, 이력 없음 |
| 이력 테이블로 이동 | 절충 |

- relay 는 **전달만 책임**. 성공 후 비즈니스 로직을 넣지 않는다(그게 실패하면 재전송할지 애매해짐).
- "컨슈머가 처리 완료했는지"는 프로듀서가 알 수 없다. 필요하면 컨슈머가 결과 이벤트(`PaymentCompleted`)를 발행하고 원래 서비스가 컨슘한다(Saga).
- `FAILED` 는 알림을 걸고, 원인을 고친 뒤 `PENDING` + `next_retry_at = now()` 로 되돌려 재발행.

---

## 13. 사용자 응답과 지연 (주문 화면이 기다려야 하나?)

```
주문하기 → TX0 { 주문 저장 + 아웃박스 } 커밋 → "주문 접수됨" 응답 (화면은 여기서 끝)
          ↓ 비동기
        relay → Kafka → 재고, 알림, 포인트 ...
```

| 상황 | 처리 |
|---|---|
| 결과에 따라 다음 화면이 달라짐 (결제 승인) | **동기 API 호출**. Kafka 는 즉시 결과가 필요한 요청에 맞지 않는다 |
| 몇 초 안에만 반영되면 됨 (주문 상태) | "처리 중" 표시 + 폴링/SSE/푸시로 갱신 |
| 사용자가 몰라도 됨 (알림, 통계, 검색) | 그냥 비동기 |

정상 경로의 지연: 1번은 폴링 주기(예: 0.5초), 2번은 거의 즉시. 리스·백오프 대기는 장애 경로에서만.

---

## 14. 3번(CDC)은 무엇이 다른가

- 상태 컬럼, 선점, retry 컬럼이 **필요 없다**. Debezium 이 테이블을 조회하지 않고 DB 로그(PostgreSQL WAL)에서 INSERT 를 읽고, 어디까지 읽었는지는 Debezium 이 offset 으로 관리한다.
- 같은 TX 에서 INSERT 후 바로 DELETE 해도 로그에 INSERT 가 남아 발행된다 → 테이블이 안 커진다.
- 보장 수준은 1·2번과 같은 at-least-once. Debezium 재시작 시 offset 커밋 직전 구간을 다시 읽어 중복이 날 수 있다.
- 장점: 짧은 지연, 로그 순서대로 발행(순서 자연스러움), 폴링 부하 없음. 대가: Kafka Connect·Debezium 운영, WAL 설정 권한, 커넥터 장애 대응. → 케이스 11

---

## 15. 헷갈렸던 것

| 질문 | 답 |
|---|---|
| 멱등 프로듀서면 중복이 없나? | `send()` 한 번 안의 재시도만. relay 가 다시 `send()` 하면 새 메시지 |
| send 가 계속 실패하면 DLT 에 쌓이나? | DLT 는 컨슈머 개념. 프로듀서 쪽은 아웃박스 `FAILED` |
| 아웃박스는 무조건 PENDING 으로 시작? | 1·2번은 그렇다. 3번은 상태 자체가 없어도 된다 |
| 비즈니스 + 아웃박스를 한 TX 로 하면 끝? | 유실은 거기서 끝. 이후는 relay 의 중복·순서·지연·실패 처리 문제 |
| 고아 복구 스케줄러가 필요한가? | 리스 방식이면 없다 |
| 리스 2분이면 사용자가 2분 기다리나? | 아니다. 장애 경로에서만, 그것도 대부분 이미 전달된 뒤의 중복 |
| BEFORE_COMMIT 에서 발행하면? | 롤백 시 없는 이벤트가 나간다. AFTER_COMMIT 이어야 한다 |
| SENT 는 "컨슈머가 처리함"인가? | 아니다. "브로커에 저장됨"까지만 |
