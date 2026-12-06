# 아웃박스 흐름 정리

케이스를 시작하기 전에 프로듀서 → Kafka → 컨슈머 전체 흐름을 질문 순서대로 정리한 문서.
케이스로 직접 확인하면 해당 문서를 고치고 `→ 케이스 NN` 을 단다.

| 문서 | 내용 |
|---|---|
| [01-producer.md](01-producer.md) | 1·2·3번 방식, 멱등 프로듀서의 범위, 재시도 두 층, 리스 방식 선점, relay 코드, 장애 시나리오, 순서, 사용자 지연 |
| [02-consumer.md](02-consumer.md) | (미리 보기) 컨슈머 스레드, 오프셋 커밋, 처리 이력 멱등, 버전으로 순서 방어, 재시도와 DLT, 확인 목록 |
| [03-thread-eventloop-future.md](03-thread-eventloop-future.md) | 블로킹·동기, 이벤트 루프, Kafka 네트워크 스레드와 Future, OS 의 역할, CPU vs I/O, Node·Redis 비교 |

## 전체 그림

```
[요청]  TX { 업무 저장 + outbox INSERT(PENDING) } 커밋 → 응답
           │
[relay] 리스 선점(짧은 TX) → send + join (TX 밖) → SENT / 백오프 / FAILED (짧은 TX)
           │                     기록 못 하면 리스 만료 후 재전송 → 중복
           ▼
[Kafka] topic = aggregate 단위, key = aggregate id, header = eventId·eventType
           │
[consumer] TX { processed_message INSERT (중복이면 건너뜀) + 업무 반영 } 커밋 → 오프셋 커밋
           │  일시 오류 → 재시도 / 영구 오류 → <토픽>-dlt
           ▼
          유실 없음(아웃박스) + 중복 무해(멱등) + 순서 방어(버전)
```

## 이 정리에서 쓰는 번호

- **1번**: 아웃박스 + 폴링
- **2번**: 아웃박스 + AFTER_COMMIT 즉시 발행 + 폴링
- **3번**: 아웃박스 + CDC
