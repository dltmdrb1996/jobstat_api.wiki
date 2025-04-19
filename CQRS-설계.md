# CQRS 및 이벤트 소싱 기반 아키텍처 설계

## 1. 개요

본 문서는 스크래핑으로 생성된 통계 정보를 제공하는 서비스의 아키텍처 설계를 설명합니다. 서비스 특성상 Command 대비 Read 요청 비율이 압도적으로 높을 것으로 예상되었으며, 통계 데이터 구조의 복잡성으로 인한 조회 성능 저하가 우려되었습니다. 이러한 문제를 해결하기 위해 **CQRS(Command Query Responsibility Segregation)** 패턴과 **이벤트 소싱(Event Sourcing)**을 도입하여 시스템을 설계했습니다.

**주요 목표:**

* 읽기/쓰기 책임 분리를 통한 성능 최적화
* 복잡한 통계 데이터 조회 성능 향상
* 이벤트 기반 아키텍처를 통한 시스템 간 느슨한 결합 및 확장성 확보
* 데이터 정합성 및 시스템 안정성 강화

**핵심 기술:**

* **CQRS:** Command 모델과 Read 모델 분리
* **Event Sourcing:** Kafka, Outbox Pattern, DLQ
* **Read Model (통계):** MongoDB, Bucket Pattern (문서 설명 기반, 코드 미포함)
* **Read Model (커뮤니티):** Redis (ID 목록 캐시 + 개별 엔티티 캐시), Lua Script
* **언어/프레임워크:** Kotlin, Spring Boot

## 2. 아키텍처 설계

### 2.1. CQRS (Command Query Responsibility Segregation)

* **Command Model:** 데이터 변경(생성, 수정, 삭제) 요청을 처리합니다. RDBMS(예: PostgreSQL)를 사용하여 데이터의 일관성과 트랜잭션을 보장합니다. (Command 모델 관련 코드는 제공되지 않았습니다.)
* **Read Model:** 데이터 조회 요청을 처리합니다. 읽기 성능에 최적화된 별도의 데이터 저장소를 사용합니다.
    * **통계 데이터:** 복잡한 구조와 빠른 조회를 위해 MongoDB를 사용하고 버킷 패턴을 적용하여 쿼리 성능을 최적화했습니다. (문서 설명 기반)
    * **커뮤니티 데이터:** 게시글, 댓글 등 자주 조회되는 데이터는 Redis를 사용하여 성능을 극대화했습니다. 캐시 효율성을 높이기 위해 ID 목록 캐시(예: 최신 게시글 ID 목록)와 개별 엔티티 캐시(예: 특정 게시글 상세 정보)를 분리하여 조합하는 방식을 사용합니다.

### 2.2. 이벤트 소싱 (Event Sourcing)

데이터 변경이 발생할 때마다 상태를 직접 수정하는 대신, 변경 사항을 **이벤트**로 정의하고 이를 순차적으로 저장 및 발행합니다. Kafka를 메시지 브로커로 사용하여 Command 모델과 Read 모델 간의 데이터를 동기화합니다.

#### 2.2.1. 이벤트 발행 안정성: Outbox Pattern

Command 모델의 트랜잭션 내에서 데이터 변경과 이벤트 발행을 원자적으로 처리하기 위해 Outbox 패턴을 적용했습니다.

1.  **이벤트 생성 및 임시 저장:** Command 처리 로직 내에서 `OutboxEventPublisher`를 통해 이벤트를 생성합니다. 생성된 이벤트는 `Outbox` 테이블에 임시 저장됩니다. 이 저장은 주 데이터 변경과 동일한 트랜잭션 내에서 이루어집니다 (`@TransactionalEventListener(phase = TransactionPhase.BEFORE_COMMIT)`).
2.  **즉시 발행 시도 (비동기):** 주 트랜잭션이 성공적으로 커밋된 후(`@TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)`), `OutboxMessageRelay`는 저장된 Outbox 이벤트를 즉시 Kafka로 발행하려고 시도합니다 (코루틴 사용).
3.  **발행 성공 시 Outbox 삭제:** Kafka 발행이 성공하면 해당 `Outbox` 레코드는 테이블에서 삭제됩니다.
4.  **발행 실패 시 스케줄러 처리:** 즉시 발행에 실패하거나 (예: Kafka 일시적 오류, 타임아웃), 애플리케이션이 중간에 종료된 경우 `Outbox` 레코드는 테이블에 남아있게 됩니다.
5.  **스케줄러 기반 재처리:** `OutboxMessageRelay`의 스케줄러(`@Scheduled`)가 주기적으로 `Outbox` 테이블을 확인하여 미처리된 이벤트를 찾아 `OutboxProcessor`를 통해 재발행을 시도합니다.
6.  **최종 실패 시 DLQ 처리:** `OutboxProcessor`는 설정된 최대 횟수(`maxRetryCount`)만큼 재시도 후에도 실패하면, 해당 이벤트를 Dead Letter Queue (DLT)로 전송하고 `Outbox` 레코드를 삭제합니다.

**관련 코드:**

* **이벤트 발행 요청:** `OutboxEventPublisher`
    ```kotlin
    // file: com/example/jobstat/core/event/outbox/OutboxEventPublisher.kt
    @Component
    class OutboxEventPublisher(
        private val applicationEventPublisher: ApplicationEventPublisher, // Spring 이벤트 발행기 사용
        private val dataSerializer: DataSerializer,
        private val eventIdGenerator: SnowflakeGenerator,
    ) {
        private val log = LoggerFactory.getLogger(this::class.java)

        fun publish(type: EventType, payload: EventPayload) {
            log.info("아웃박스 이벤트 생성: type=$type, payloadType=${payload::class.simpleName}")
            try {
                val eventId = eventIdGenerator.nextId()
                val event = Event.of(eventId = eventId, type = type, payload = payload)
                           .toJson(dataSerializer) // 이벤트 객체를 JSON으로 직렬화

                // Outbox 엔티티 생성
                val outbox = Outbox.create(eventType = type, event = event)

                log.info("아웃박스 이벤트 발행 요청: eventId=$eventId, type=$type")
                // Spring 이벤트 발행 -> OutboxMessageRelay가 수신
                applicationEventPublisher.publishEvent(outbox)
                log.info("아웃박스 이벤트 발행 요청 완료: type=$type")
            } catch (e: Exception) {
                log.error("아웃박스 이벤트 발행 중 오류: type=$type, error=${e.message}", e)
                throw e
            }
        }
    }
    ```
* **Outbox 저장 및 발행/재처리 릴레이:** `OutboxMessageRelay`
    ```kotlin
    // file: com/example/jobstat/core/event/outbox/OutboxMessageRelay.kt
    @Component
    class OutboxMessageRelay(/* ... */) : DisposableBean {
        // ... (코루틴 스코프, 의존성 주입)

        // 메인 트랜잭션 커밋 *전* Outbox 테이블에 저장
        @TransactionalEventListener(phase = TransactionPhase.BEFORE_COMMIT)
        fun saveOutboxOnEvent(outbox: Outbox) {
            log.info("아웃박스 저장 시도 (BEFORE_COMMIT 리스너): id=${outbox.id}, type=${outbox.eventType}")
            outboxRepository.save(outbox)
            // ... (로그 및 예외 처리)
        }

        // 메인 트랜잭션 커밋 *후* 즉시 발행 시도 (비동기)
        @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
        fun publishEventAsync(outbox: Outbox) {
            log.info("트랜잭션 커밋 확인, 즉시 발행 시도 (비동기): id=${outbox.id}, type=${outbox.eventType}")
            coroutineScope.launch { // 비동기 실행
                publishEventExecute(outbox)
            }
        }

        private suspend fun publishEventExecute(outbox: Outbox) {
            // ... (Kafka 발행 로직)
            try {
                // KafkaTemplate을 사용하여 비동기 send 후 결과 대기 (타임아웃 설정)
                withTimeout(kafkaSendTimeoutSeconds.toDuration(DurationUnit.SECONDS)) {
                    outboxKafkaTemplate.send(outbox.eventType.topic, outbox.id.toString(), outbox.event).await()
                }
                // 발행 성공 시 Outbox 레코드 삭제
                withContext(Dispatchers.IO) {
                    outboxRepository.deleteById(outbox.id)
                    // ... (로그)
                }
            } catch (e: Exception) {
                // 타임아웃 또는 기타 발행 오류 시 로그 남기고 종료 (스케줄러가 처리)
                log.warn("즉시 발행 실패 ... 스케줄러가 재시도합니다.", e)
            }
        }

        // 스케줄러: 미처리 Outbox 항목 주기적 처리
        @Scheduled(/* ... */)
        fun publishPendingEvents() {
            val pendingOutboxes = outboxRepository.findByRetryCountLessThanAndCreatedAtLessThanEqual(/* ... */)
            if (pendingOutboxes.isNotEmpty()) {
                pendingOutboxes.forEach { outbox ->
                    try {
                        // OutboxProcessor에 처리 위임 (재시도 및 DLT 로직 포함)
                        outboxProcessor.processOutboxItem(outbox)
                    } catch (itemError: Exception) {
                        log.error("개별 Outbox 항목 처리 중 트랜잭션 오류 발생 ...", itemError)
                    }
                }
            }
        }
        // ... (destroy 메소드)
    }
    ```
* **Outbox 재시도 및 DLT 처리:** `OutboxProcessor`
    ```kotlin
    // file: com/example/jobstat/core/event/outbox/OutboxProcessor.kt
    @Component
    class OutboxProcessor(/* ... */) {
        @Transactional // 각 항목 처리는 개별 트랜잭션으로
        fun processOutboxItem(outbox: Outbox) {
            if (outbox.retryCount >= maxRetryCount) return // 이미 최대 재시도 횟수 도달 시 건너<0xEB><0x8E>>

            log.info("아웃박스 처리 시작 (스케줄러): id=${outbox.id}, retryCount=${outbox.retryCount}")
            retryEventExecute(outbox)
        }

        private fun retryEventExecute(outbox: Outbox) {
            try {
                // Kafka 재전송 시도
                outboxKafkaTemplate.send(/* ... */).get(kafkaSendTimeoutSeconds, TimeUnit.SECONDS)
                // 성공 시 Outbox 레코드 삭제
                outboxRepository.deleteById(outbox.id)
                log.info("이벤트 재시도 성공 및 Outbox 삭제: id=${outbox.id}")
            } catch (e: Exception) {
                // 실패 시 처리
                log.error("이벤트 재시도 실패: id=${outbox.id}, error='${e.message}'", e)
                processFailedAttempt(outbox, e.message ?: "Unknown Error")
            }
        }

        private fun processFailedAttempt(outbox: Outbox, errorMessage: String) {
            val nextRetryCount = outbox.retryCount + 1
            if (nextRetryCount >= maxRetryCount) {
                // 최대 재시도 횟수 도달 -> DLT 전송 시도
                log.warn("최대 재시도 횟수 도달. DLT 전송 시도: id=${outbox.id}")
                attemptDltSendAndUpdateStatus(outbox, nextRetryCount, errorMessage)
            } else {
                // 재시도 횟수 증가 및 저장 (다음 스케줄러 실행 시 재시도)
                outbox.incrementRetryCount()
                outboxRepository.save(outbox)
                log.info("재시도 횟수 증가: id=${outbox.id}, newRetryCount=${outbox.retryCount}")
            }
        }

        private fun attemptDltSendAndUpdateStatus(outbox: Outbox, finalRetryCount: Int, errorMessage: String) {
            var dltSendSuccessful = false
            try {
                // DLT 토픽 및 헤더 준비 (실패 정보 포함)
                val dltTopic = outbox.eventType.topic + dltSuffix
                val headers = listOf<Header>(/* ... CustomDltHeaders 사용 ... */)
                val producerRecord = ProducerRecord<String, String>(dltTopic, /* ... */, headers)

                // DLT로 메시지 전송
                outboxKafkaTemplate.send(producerRecord).get(kafkaSendTimeoutSeconds, TimeUnit.SECONDS)
                dltSendSuccessful = true
                log.info("Outbox 실패 메시지 DLT 전송 성공: id=${outbox.id}")
            } catch (e: Exception) {
                log.error("치명적 오류: Outbox 실패 메시지 DLT 전송 실패! Outbox 레코드 유지. 수동 확인 필요.", e)
            }

            // DLT 전송 결과에 따라 Outbox 처리
            if (dltSendSuccessful) {
                outboxRepository.deleteById(outbox.id) // DLT 성공 시 Outbox 삭제
            } else {
                // DLT 실패 시 Outbox 레코드 유지 및 최종 재시도 횟수 기록 (Dirty Check 활용)
                if (outbox.retryCount < finalRetryCount) {
                     outbox.retryCount = finalRetryCount
                }
                 log.warn("DLT 전송 실패로 Outbox 레코드 유지 및 retryCount 업데이트: id=${outbox.id}")
            }
        }
        // ... (extractEventMetadata)
    }
    ```

#### 2.2.2. 이벤트 소비 및 처리

* **Consumer:** `AbstractEventConsumer`를 상속받아 구현합니다 (`CommunityReadEventConsumer`, `CommunityCommandEventConsumer`). `@KafkaListener`로 특정 토픽을 구독합니다.
* **Retry & DLQ:** `@RetryableTopic` 애노테이션을 사용하여 메시지 처리 실패 시 자동으로 재시도하고, 최종 실패 시 DLT로 메시지를 보냅니다. Spring Kafka가 재시도 및 DLT 라우팅을 관리합니다.
* **Handler:** `EventHandlerRegistry`는 수신된 이벤트 타입에 맞는 핸들러(`EventHandlingUseCase` 구현체)를 찾아 이벤트 처리를 위임합니다.
* **Idempotency:** Read 모델 업데이트 시 Lua 스크립트 내에서 이벤트 타임스탬프(`eventTs`)를 비교하여 최신 이벤트만 처리하고, 순서가 뒤바뀐(out-of-order) 이벤트나 중복 이벤트를 처리하지 않도록 하여 멱등성을 일부 보장합니다.

**관련 코드:**

* **이벤트 컨슈머:** `CommunityReadEventConsumer`
    ```kotlin
    // file: com/example/jobstat/community_read/event/CommunityReadEventConsumer.kt
    @Component
    class CommunityReadEventConsumer : AbstractEventConsumer() {
        // ... (topic, groupId)

        @RetryableTopic( // Spring Kafka의 재시도 및 DLT 처리 기능 활성화
            attempts = "\${kafka.consumer.community-read.retry.attempts:3}",
            backoff = Backoff(/* ... */),
            dltTopicSuffix = "\${kafka.consumer.common.dlt-suffix:.DLT}",
            autoCreateTopics = "\${kafka.consumer.common.auto-create-dlt:false}",
        )
        @KafkaListener(
            topics = ["\${kafka.consumer.community-read.topic:community-read}"],
            groupId = "\${kafka.consumer.community-read.group-id:community-read-group}",
            containerFactory = "kafkaListenerContainerFactory", // Kafka 설정 Bean 이름
        )
        fun receiveEvent(event: String, ack: Acknowledgment) {
            log.info("[{}] Kafka 메시지 수신 시도 ...", this::class.simpleName)
            // 추상 클래스의 consumeEvent 호출 -> 파싱 -> 핸들러 위임
            super.consumeEvent(event, ack)
        }
    }
    ```
* **이벤트 핸들러 레지스트리:** `EventHandlerRegistry`
    ```kotlin
    // file: com/example/jobstat/core/event/consumer/EventHandlerRegistry.kt
    @Component
    class EventHandlerRegistry(
        private val handlers: List<EventHandlingUseCase<*, *, *>>, // Spring이 모든 핸들러 구현체 주입
    ) : EventHandlerRegistryService {
        // ... (Map 초기화 등)

        @PostConstruct // Bean 생성 후 초기화
        fun init() {
            handlers.forEach { handler -> registerHandler(handler) }
            // ... (로그)
        }

        private fun registerHandler(handler: EventHandlingUseCase<*, *, *>) {
            val eventType = handler.eventType
            handlerMap.computeIfAbsent(eventType) { mutableListOf() }.add(handler)
            // ... (로그)
        }

        // 이벤트 타입에 맞는 핸들러 목록 반환
        override fun getHandlersForEventType(eventType: EventType): List<EventHandlingUseCase<*, *, *>> {
            return handlerMap[eventType] ?: emptyList()
        }

        // 이벤트 처리 위임
        fun processEvent(event: Event<out EventPayload>) {
            val targetHandlers = getHandlersForEventType(event.type)
            if (targetHandlers.isEmpty()) { /* ... 경고 로그 ... */ return }

            targetHandlers.forEach { handler ->
                try {
                    handler.invoke(event) // 핸들러 실행
                } catch (e: Exception) {
                    // 예외 발생 시 로그 남기고 다시 던짐 -> @RetryableTopic이 처리
                    log.error("핸들러 실행 실패 ... 예외 전파됨.", e)
                    throw e
                }
            }
        }
        // ...
    }
    ```
* **구체적인 이벤트 핸들러 예시:** `BoardCreatedHandler`
    ```kotlin
    // file: com/example/jobstat/community_read/usecase/handler/BoardCreatedHandler.kt
    @Component
    class BoardCreatedHandler(
        @Qualifier("communityEventHandlerVerLua") // Lua 스크립트 사용하는 핸들러 구현체 주입
        private val communityEventHandler: CommunityEventHandler,
    ) : EventHandlingUseCase<EventType, BoardCreatedEventPayload, Unit>() {
        override val eventType: EventType = EventType.BOARD_CREATED // 이 핸들러가 처리할 이벤트 타입

        @Transactional // 필요 시 트랜잭션 적용
        override fun execute(payload: BoardCreatedEventPayload) {
            // 실제 처리 로직 위임
            communityEventHandler.handleBoardCreated(payload)
        }
    }
    ```

#### 2.2.3. Dead Letter Queue (DLQ) 처리

* **발행 실패:** Outbox 패턴 처리 중 최대 재시도 횟수를 초과하면 `OutboxProcessor`가 DLT로 메시지를 보냅니다. 이때 실패 원인 등의 정보를 Kafka 메시지 헤더(`CustomDltHeaders`)에 추가합니다.
* **소비 실패:** `@RetryableTopic`에 의해 최종적으로 실패한 메시지는 Spring Kafka에 의해 DLT로 보내집니다. 이때 Spring Kafka는 실패 관련 정보(예외 메시지, 스택 트레이스 등)를 표준 헤더(`KafkaHeaders`)에 추가합니다.
* **DLT Consumer:** `DLTConsumer`는 모든 DLT 토픽(`.*\\.DLT`)을 구독합니다. 수신된 메시지의 헤더를 분석하여 발행 실패인지 소비 실패인지 구분하고, 관련 정보를 추출하여 `DeadLetterTopicEvent` 엔티티로 만들어 RDBMS에 영구 저장합니다. 이를 통해 실패한 메시지를 추후 분석하거나 수동으로 재처리할 수 있습니다.

**관련 코드:**

* **DLT 컨슈머:** `DLTConsumer`
    ```kotlin
    // file: com/example/jobstat/core/event/dlt/DLTConsumer.kt
    @Component
    class DLTConsumer(
        private val deadLetterTopicRepository: DeadLetterTopicRepository,
        // ...
    ) {
        @KafkaListener(
            topicPattern = ".*\\.DLT", // 모든 .DLT 토픽 구독
            groupId = "\${dlt.consumer.group-id:dlt-persistence-group}",
            containerFactory = "kafkaListenerContainerFactory",
        )
        fun processDltMessage(record: ConsumerRecord<String, String>, ack: Acknowledgment) {
            val headers = record.headers()
            val originalPayload = record.value()
            // ... (원본 토픽, 키 등 정보 추출)

            try {
                // 실패 출처 확인 (Outbox 발행 실패 or 소비자 핸들링 실패)
                val failureSourceHeader = getHeaderAsString(headers, CustomDltHeaders.X_FAILURE_SOURCE)
                val isOutboxFailure = failureSourceHeader != null

                val eventId: String
                val eventType: String
                val retryCount: Int
                val lastError: String

                // 이벤트 메타데이터 추출 (페이로드 JSON 파싱 시도)
                val (parsedEventId, parsedEventType) = extractEventMetadata(originalPayload, /* ... */)

                if (isOutboxFailure) {
                    // Outbox 발행 실패 정보 추출 (Custom Headers)
                    retryCount = getHeaderAsString(headers, CustomDltHeaders.X_RETRY_COUNT)?.toIntOrNull() ?: -1
                    lastError = getHeaderAsString(headers, CustomDltHeaders.X_LAST_ERROR) ?: "N/A"
                    eventId = parsedEventId
                    eventType = parsedEventType
                } else {
                    // 소비자 핸들링 실패 정보 추출 (Spring Kafka Standard Headers)
                    val exceptionMessage = getHeaderAsString(headers, KafkaHeaders.EXCEPTION_MESSAGE) ?: "N/A"
                    // ... (스택 트레이스 등에서 주요 정보 추출) ...
                    lastError = /* ... 추출된 오류 정보 ... */
                    retryCount = -1 // 소비자 실패는 재시도 횟수 없음
                    eventId = parsedEventId
                    eventType = parsedEventType
                }

                // DeadLetterTopicEvent 엔티티 생성 및 DB 저장
                val dltEvent = createAndSaveDltEvent(
                    eventId = eventId, eventType = eventType, retryCount = retryCount,
                    failureSource = failureSourceHeader ?: SUBSCRIBER_FAILURE_SOURCE,
                    lastError = lastError, payload = originalPayload
                )
                log.info("DLT 메시지를 DB에 성공적으로 저장: dbId=${dltEvent.id}")
                ack.acknowledge() // 처리 완료 후 Ack
            } catch (e: Exception) {
                log.error("치명적 오류: DLT 메시지를 DB에 저장 실패! 수동 조치 필요.", e)
                // Ack를 하지 않아 메시지가 다시 처리될 수 있도록 함 (Kafka 설정에 따라)
            }
        }
        // ... (extractEventMetadata, createAndSaveDltEvent, getHeaderAsString)
    }
    ```
* **DLT 저장 엔티티:** `DeadLetterTopicEvent`
    ```kotlin
    // file: com/example/jobstat/core/event/dlt/DeadLetterTopicEvent.kt
    @Entity
    @Table(name = "dead_letter_topic")
    class DeadLetterTopicEvent private constructor(
        @Column(nullable = false, length = 255, name = "event_id") val eventId: String,
        @Column(nullable = false, length = 100, name = "event_type") val eventType: String,
        @Column(nullable = false, name = "retry_count") val retryCount: Int, // Outbox 발행 실패 시 유효
        @Column(nullable = false, length = 50, name = "failure_source") val failureSource: String, // 실패 지점 (Publisher/Consumer)
        @Column(nullable = true, length = 2000, name = "last_error") val lastError: String?, // 마지막 오류 메시지
        @Lob @Column(nullable = false, columnDefinition = "TEXT", name = "payload") val payload: String, // 원본 메시지 페이로드
    ) : AuditableEntitySnow() {
        // ... (팩토리 메소드)
    }
    ```

### 2.3. Read Model Update (Redis Lua Script)

커뮤니티 기능의 Read Model (Redis) 업데이트 시 데이터 정합성과 성능을 위해 Redis Lua 스크립트를 적극적으로 활용합니다.

* **Atomicity:** 여러 Redis 명령을 하나의 Lua 스크립트로 묶어 원자적으로 실행합니다. 예를 들어, 게시글 생성 이벤트 처리 시 상세 정보 저장, 목록 추가, 카운터 증가 등의 작업을 하나의 스크립트로 처리합니다.
* **Event Timestamp Check:** Lua 스크립트 내에서 처리하려는 이벤트의 타임스탬프(`eventTs`)와 Redis에 마지막으로 기록된 타임스탬프를 비교합니다. 현재 이벤트가 더 최신일 경우에만 업데이트를 수행하여, 이벤트 순서가 뒤바뀌어 도착하는 문제를 방지하고 멱등성을 확보합니다. (예: `if currentTs >= eventTs then return 0 end -- Skip`)
* **Performance:** 필요한 데이터를 Redis 내에서 조회하고 업데이트 로직을 수행하므로, 애플리케이션과 Redis 서버 간의 네트워크 왕복 횟수를 최소화하여 성능을 최적화합니다.

**관련 코드:**

* **Lua 스크립트 정의:** `ReadSideLuaScriptConfig`
    ```kotlin
    // file: com/example/jobstat/community_read/utils/config/ReadSideLuaScriptConfig.kt
    @Configuration
    class ReadSideLuaScriptConfig {
        // ... (결과 코드 상수)

        @Bean
        fun applyBoardCreationScript(): RedisScript<Long> {
            val script = DefaultRedisScript<Long>()
            script.setScriptText("""
            -- KEYS[1]: detailKey, KEYS[2]: allListKey, KEYS[3]: categoryListKey,
            -- KEYS[4]: countKey, KEYS[5]: eventTsKey
            -- ARGV[1]: boardJson, ARGV[2]: boardIdStr, ARGV[3]: categoryIdStr,
            -- ARGV[4]: score, ARGV[5]: eventTs, ARGV[6]: allListLimit,
            -- ARGV[7]: categoryListLimit, ARGV[8]: tsTtlSeconds

            local eventTsKey = KEYS[5]
            local eventTs = tonumber(ARGV[5])
            local currentTs = tonumber(redis.call('HGET', eventTsKey, 'ts') or '0')

            -- 현재 저장된 타임스탬프보다 이전 이벤트면 처리 건너<0xEB><0x8E>> (멱등성)
            if currentTs >= eventTs then return 0 end -- Skip

            redis.call('SET', KEYS[1], ARGV[1]) -- 상세 정보 저장
            redis.call('ZADD', KEYS[2], ARGV[4], ARGV[2]) -- 전체 목록 추가 (Score: eventTs)
            redis.call('ZREMRANGEBYRANK', KEYS[2], 0, -(tonumber(ARGV[6]) + 1)) -- 목록 크기 제한

            if KEYS[3] ~= "" and ARGV[3] ~= "" then -- 카테고리 목록 처리
                redis.call('ZADD', KEYS[3], ARGV[4], ARGV[2])
                redis.call('ZREMRANGEBYRANK', KEYS[3], 0, -(tonumber(ARGV[7]) + 1))
            end
            redis.call('INCR', KEYS[4]) -- 전체 개수 증가

            -- 이벤트 타임스탬프 업데이트 및 TTL 설정
            redis.call('HSET', eventTsKey, 'ts', eventTs)
            redis.call('EXPIRE', eventTsKey, tonumber(ARGV[8]))

            return 1 -- Success
            """.trimIndent())
            script.resultType = Long::class.java
            return script
        }

        // ... (다른 Lua 스크립트 Bean 정의들: applyBoardUpdateScript, applyBoardDeletionScript 등)
    }
    ```
* **Lua 스크립트 실행:** `CommunityEventHandlerVerLua`, `RedisCommunityEventUpdateRepository`
    ```kotlin
    // file: com/example/jobstat/community_read/repository/impl/RedisCommunityEventUpdateRepository.kt
    @Repository
    class RedisCommunityEventUpdateRepository(/* ... RedisScript 주입 ... */) : CommunityEventUpdateRepository {
        // ...

        override fun applyBoardCreation(payload: BoardCreatedEventPayload): Boolean {
            // ... (KEYS, ARGV 준비) ...
            val keys = listOf(/* ... */)
            val args = arrayOf(/* ... */)
            // 준비된 Script, Keys, Args 로 Lua 스크립트 실행
            return executeScript(applyBoardCreationScript, keys, args, "게시글 생성") == ReadSideLuaScriptConfig.SCRIPT_RESULT_SUCCESS
        }

        private fun executeScript(script: RedisScript<Long>, keys: List<String>, args: Array<String>, operationDesc: String): Long =
            try {
                val result = redisTemplate.execute(script, keys, *args) // 스크립트 실행
                if (result == null) { /* ... 오류 처리 ... */ }
                if (result == ReadSideLuaScriptConfig.SCRIPT_RESULT_SKIPPED) { /* ... 로그 ... */ }
                result
            } catch (e: Exception) {
                /* ... 오류 처리 ... */
            }
    }
    ```

### 2.4. Read Model Querying (Cache + Fallback)

Read Model 조회 시 Redis 캐시를 우선적으로 사용하고, 캐시에 데이터가 없거나 부족할 경우 Command 모델 측 API 클라이언트(`BoardClient`, `CommentClient`)를 통해 데이터를 조회(Fallback)하여 캐시를 채우는 **Cache-Aside** 패턴을 사용합니다.

* **ID 목록 조회:** 최신순/카테고리별/랭킹별 게시글 ID 목록 등은 Redis의 Sorted Set에 저장하여 관리합니다. 조회 시 Redis에서 먼저 조회합니다.
* **상세 정보 조회:** 개별 게시글/댓글 상세 정보는 ID를 키로 하여 JSON 문자열 형태로 Redis에 저장합니다. 조회 시 Redis에서 먼저 조회합니다.
* **캐시 미스 처리:** Redis에서 ID 목록이나 상세 정보를 찾지 못하면, `BoardClient` 또는 `CommentClient`를 통해 Command 서비스(또는 원본 데이터 소스)에 해당 데이터를 요청합니다.
* **캐시 채우기:** Fallback을 통해 가져온 데이터는 다시 Redis 캐시에 저장하여 다음 조회 시 캐시 히트율을 높입니다.
* **데이터 조합:** ID 목록과 상세 정보를 조합하여 최종 응답 데이터를 구성합니다.

**관련 코드:**

* **조회 서비스 구현:** `CommunityReadServiceImpl`
    ```kotlin
    // file: com/example/jobstat/community_read/service/CommunityReadServiceImpl.kt
    @Service
    class CommunityReadServiceImpl(/* ... Repositories, Clients 주입 ... */) : CommunityReadService {

        // 단일 게시글 조회 (캐시 -> DB Fallback)
        override fun getBoardByIdWithFetch(boardId: Long): BoardReadModel =
            boardDetailRepository.findBoardDetail(boardId) // 1. 캐시 조회 (Redis)
                ?: fetchAndCacheBoard(boardId) // 2. 캐시 미스 시 Fallback 함수 호출

        private fun fetchAndCacheBoard(boardId: Long): BoardReadModel {
            log.debug("게시글 상세 캐시 미스: {}. Command 서버에서 조회합니다.", boardId)
            // 3. Command 서버 클라이언트 호출
            val fromDb = boardClient.fetchBoardById(boardId)
                ?: throw AppException.fromErrorCode(ErrorCode.RESOURCE_NOT_FOUND, "게시글 $boardId 없음")
            // 4. 조회된 데이터를 캐시에 저장
            boardDetailRepository.saveBoardDetail(fromDb, System.currentTimeMillis())
            return fromDb
        }

        // ID 목록으로 여러 게시글 조회 (캐시 -> DB Fallback)
        override fun getBoardByIdsWithFetch(boardIds: List<Long>): List<BoardReadModel> =
            fetchDetailsWithCache( // 공통 로직 사용
                ids = boardIds,
                findInCache = boardDetailRepository::findBoardDetails, // 캐시 조회 함수
                fetchFromSource = boardClient::fetchBoardsByIds, // Fallback 함수 (Command 클라이언트)
                saveToCache = boardDetailRepository::saveBoardDetails, // 캐시 저장 함수
                idExtractor = { board -> board.id },
                entityName = "게시글",
            )

        // 커서 기반 최신 게시글 목록 조회 (캐시 -> DB Fallback)
        override fun getLatestBoardsByCursor(lastBoardId: Long?, limit: Long): List<BoardReadModel> =
            getItemsWithFallbackInternal( // 공통 로직 사용
                readFromCache = { boardIdListRepository.readAllByTimeByCursor(lastBoardId, limit) }, // 캐시 ID 목록 조회
                fetchFromDb = { cachedIds -> // Fallback ID 목록 조회
                    val effectiveLastId = cachedIds.lastOrNull() ?: lastBoardId
                    // Command 클라이언트 통해 ID 목록 조회
                    fetchLatestBoardIdsAfter(effectiveLastId, limit.toInt())
                },
                fetchDetails = ::getBoardByIdsWithFetch, // ID 목록으로 상세 정보 조회 (위 함수 재사용)
                limit = limit,
                logMessage = "최신 게시글 커서 (LastID: $lastBoardId, Limit: $limit)",
            )

        // 여러 상세 정보 조회 및 캐싱 공통 로직
        private fun <T : Any> fetchDetailsWithCache(
            ids: List<Long>, findInCache: (List<Long>) -> Map<Long, T>,
            fetchFromSource: (List<Long>) -> List<T>?, saveToCache: (List<T>, Long) -> Unit,
            idExtractor: (T) -> Long, entityName: String
        ): List<T> {
            if (ids.isEmpty()) return emptyList()

            val cachedMap = findInCache(ids) // 1. 캐시에서 일괄 조회
            val foundIds = cachedMap.keys
            val results = mutableListOf<T>()
            results.addAll(cachedMap.values)

            val missingIds = ids.filter { !foundIds.contains(it) } // 2. 캐시에 없는 ID 찾기
            if (missingIds.isNotEmpty()) {
                // 3. 없는 ID는 원본 소스(Command 서버)에서 조회
                val fetchedItems = fetchFromSource(missingIds) ?: emptyList()
                if (fetchedItems.isNotEmpty()) {
                    // 4. 조회된 데이터를 캐시에 저장
                    saveToCache(fetchedItems, System.currentTimeMillis())
                    results.addAll(fetchedItems)
                }
            }
            // 5. 원본 ID 순서대로 결과 조합
            val resultMap = results.associateBy { idExtractor(it) }
            return ids.mapNotNull { resultMap[it] }
        }

        // ... (getItemsWithFallbackInternal, getPageWithFallbackInternal 등 유사한 패턴의 다른 조회 메소드)
    }
    ```

## 3. 결과

* **성능 향상:** CQRS 아키텍처 적용으로 읽기 작업과 쓰기 작업을 분리하여, 읽기 중심의 서비스 환경에서 복잡한 통계 조회 요청에도 **평균 100ms 이내**의 빠른 응답 속도를 달성했습니다.
* **안정적인 대용량 처리:** Redis 캐시 및 최적화된 데이터 구조(ID 목록 + 개별 엔티티 캐시)를 통해 **10만 건 이상의 게시글·댓글 데이터**를 안정적으로 처리하고 조회 성능을 확보했습니다.
* **데이터 정합성 및 신뢰성:** Kafka 기반 이벤트 소싱과 Outbox 패턴, 재시도 로직, DLQ 처리를 통해 시스템 전반의 **데이터 정합성**과 **이벤트 전달 신뢰성**을 크게 향상시켰습니다. Read Model 업데이트 시 Lua 스크립트와 타임스탬프 비교를 통해 멱등성을 확보하고 데이터 불일치 가능성을 최소화했습니다.

## 4. 참고사항

* 본 문서에서 설명된 통계 정보 Read Model (MongoDB) 관련 구체적인 코드는 제공되지 않았습니다. 설명은 초기 요구사항 분석 내용을 기반으로 합니다. 현재 제공된 코드는 주로 커뮤니티 기능의 Read Model (Redis) 및 이벤트 소싱 인프라에 중점을 둡니다.