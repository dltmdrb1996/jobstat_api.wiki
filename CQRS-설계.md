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
* **Read Model (통계):** MongoDB, 사전 집계된 문서 구조 (Pre-aggregated Documents)
* **Read Model (커뮤니티):** Redis (ID 목록 캐시 + 개별 엔티티 캐시), Lua Script
* **언어/프레임워크:** Kotlin, Spring Boot

## 2. 아키텍처 설계

### 2.1. CQRS (Command Query Responsibility Segregation)

* **Command Model:** 데이터 변경(생성, 수정, 삭제) 요청을 처리합니다. RDBMS(예: PostgreSQL)를 사용하여 데이터의 일관성과 트랜잭션을 보장합니다. (Command 모델 관련 코드는 제공되지 않았습니다.)
* **Read Model:** 데이터 조회 요청을 처리합니다. 읽기 성능에 최적화된 별도의 데이터 저장소를 사용합니다. 목적에 따라 MongoDB와 Redis를 사용합니다.

### 2.2. Read Model 설계

#### 2.2.1. 통계 Read Model (MongoDB)

* **목표 및 특징:**
    * 스크래핑으로 수집된 원본 데이터는 구조가 복잡하고, 서비스에서 요구하는 통계 정보(평균, 분포, 추세 등)를 제공하기 위해 실시간 집계 시 성능 저하가 예상되었습니다.
    * 통계 정보는 정확성이 매우 중요하며, 다양한 기준으로 집계된 결과를 빠르게 조회해야 합니다.
    * 이를 해결하기 위해 **MongoDB**를 통계 Read Model의 저장소로 선택했습니다. MongoDB의 유연한 문서 구조는 복잡한 통계 데이터를 표현하기에 적합합니다.
    * 핵심 전략은 **미리 계산되고 가공된 통계 데이터를 MongoDB 문서 형태로 저장**하는 것입니다. 이는 조회 시점에 복잡한 계산이나 집계를 수행할 필요 없이 저장된 문서를 바로 읽어 성능을 극대화하기 위함입니다. (이는 설계 단계에서 언급된 "버킷 패턴 적용"과 유사한 목표를 가집니다.)

* **데이터 구조 (`*StatsDocument`):**
    * 각 통계 유형(기술 스택, 직무, 산업 등)별로 별도의 컬렉션(`skill_stats_monthly`, `company_stats_monthly` 등)을 사용합니다.
    * 각 문서는 특정 엔티티(`entityId`, 예: 스킬 ID)와 특정 기준 시점(`baseDate`, 예: "202501")에 대한 **집계된 통계 정보 스냅샷**을 나타냅니다.
    * 문서 내에는 기본적인 통계 수치(`stats` 필드: 공고 수, 평균 연봉, 성장률 등) 뿐만 아니라, 다양한 차원(경력, 회사 규모, 산업 등)으로 **미리 집계된 분포 데이터**가 리스트 또는 중첩된 문서 형태로 저장됩니다.
        * **예시 (`SkillStatsDocument`):**
            * `stats`: 해당 스킬의 전반적인 통계 (평균 연봉, 공고 수, 성장률 등)
            * `experienceLevels`: 경력 구간별 공고 수, 평균 연봉 분포
            * `companySizeDistribution`: 회사 규모별 분포
            * `industryDistribution`: 산업별 분포
            * `rankings`: 다양한 기준(급여, 수요 등)에 따른 해당 스킬의 랭킹 정보
    * 이러한 구조는 조회 시 필요한 대부분의 정보를 단일 문서 읽기 작업으로 가져올 수 있도록 설계되었습니다.

    ```kotlin
    // file: com/example/jobstat/statistics_read/stats/document/SkillStatsDocument.kt
    @Document(collection = "skill_stats_monthly")
    class SkillStatsDocument(
        // ... (공통 필드: id, entityId, baseDate, period)
        @Field("name") val name: String, // 스킬 이름
        @Field("stats") override val stats: SkillStats, // 공통 및 스킬 특화 통계
        @Field("experience_levels") val experienceLevels: List<SkillExperienceLevel>, // 경력별 분포 (사전 집계)
        @Field("company_size_distribution") val companySizeDistribution: List<CompanySizeDistribution>, // 규모별 분포 (사전 집계)
        @Field("industry_distribution") val industryDistribution: List<IndustryDistribution>, // 산업별 분포 (사전 집계)
        // ... (기타 필드: isSoftSkill, relatedJobCategories 등)
        @Field("rankings") override val rankings: Map<RankingType, SkillRankingInfo>, // 랭킹 정보
    ) : BaseStatsDocument(id, baseDate, period, entityId, stats, mapOf()) {

        // --- 중첩된 통계/분포 데이터 클래스 정의 ---
        data class SkillStats(/* ... */) : CommonStats(/* ... */)
        data class SkillExperienceLevel(/* ... */) : CommonDistribution(/* ... */)
        // ... (CompanySizeDistribution, IndustryDistribution 등)
        data class SkillRankingInfo(/* ... */) : RankingInfo
        // ...
    }
    ```

* **랭킹 데이터:** 주요 랭킹 정보는 통계 문서 내 `rankings` 필드에 포함될 수 있지만, 전체 랭킹 목록 등은 별도의 `*RankingsDocument` 컬렉션 (예: `skill_salary_rankings`)에 페이지 단위로 저장되어 관리됩니다. 이를 통해 특정 랭킹 페이지를 효율적으로 조회할 수 있습니다.

    ```kotlin
    // file: com/example/jobstat/statistics_read/rankings/document/SkillSalaryRankingsDocument.kt
    @Document(collection = "skill_salary_rankings")
    class SkillSalaryRankingsDocument(
        // ... (공통 필드: id, page, baseDate, period)
        @Field("metrics") override val metrics: SkillSalaryMetrics, // 해당 랭킹 페이지/타입에 대한 메타 정보
        @Field("rankings") override val rankings: List<SkillSalaryRankingEntry>, // 실제 랭킹 항목 리스트
    ) : SimpleRankingDocument<SkillSalaryRankingsDocument.SkillSalaryRankingEntry>(/* ... */) {
        // ... (중첩된 데이터 클래스 정의)
    }
    ```

* **조회 방식:**
    * 통계 데이터 조회는 `StatsAnalysisService`를 통해 이루어집니다.
    * 서비스는 `StatsType`을 기반으로 `StatsRepositoryRegistry`에서 적절한 MongoDB Repository (`StatsMongoRepository` 구현체)를 찾아 사용합니다.
    * **Cache-Aside 패턴 적용:**
        1.  `StatsBulkCacheManager` (내부적으로 Redis 사용 추정)를 통해 캐시를 먼저 조회합니다. 캐시 키는 `baseDate`, `statsType`, `entityId` 등을 조합하여 생성됩니다.
        2.  캐시에 데이터가 있으면 즉시 반환합니다.
        3.  캐시 미스 시, 해당 `StatsMongoRepository`를 통해 MongoDB에서 필요한 통계 문서를 조회합니다.
        4.  조회된 데이터는 다시 캐시에 저장한 후 반환합니다.
    * 벌크 조회(`findStatsByEntityIdsAndBaseDate`) 시에는 여러 키에 대해 캐시를 일괄 조회하고, 미스된 ID들에 대해서만 MongoDB 조회를 수행하여 성능을 최적화합니다.

    ```kotlin
    // file: com/example/jobstat/statistics_read/stats/service/StatsAnalysisServiceImpl.kt
    @Service
    class StatsAnalysisServiceImpl(
        private val statsRepositoryRegistry: StatsRepositoryRegistry, // Repository 관리
        private val statsBulkCacheManager: StatsBulkCacheManager, // 캐시 관리
    ) : StatsAnalysisService {

        override fun <T : BaseStatsDocument> findStatsByEntityIdAndBaseDate(
            statsType: StatsType, baseDate: BaseDate, entityId: Long
        ): T? {
            val cacheKey = statsBulkCacheManager.createCacheKey(baseDate, statsType, entityId)
            // 1. 캐시 조회
            val cached = statsBulkCacheManager.get<T>(cacheKey)
            if (cached != null) return cached

            // 2. 캐시 미스 시 DB 조회 (Repository 사용)
            val repository = statsRepositoryRegistry.getRepository<T>(statsType)
            val result = repository.findByEntityIdAndBaseDate(entityId, baseDate)

            // 3. 조회 결과 캐싱
            if (result != null) {
                statsBulkCacheManager.put(cacheKey, result)
            }
            return result
        }

        override fun <T : BaseStatsDocument> findStatsByEntityIdsAndBaseDate(
            statsType: StatsType, baseDate: BaseDate, entityIds: List<Long>
        ): Map<Long, T?> {
            if (entityIds.isEmpty()) return emptyMap()

            val cacheKeys = entityIds.associateWith { /* ... cache key 생성 ... */ }
            // 1. 캐시 일괄 조회
            val cachedResults = statsBulkCacheManager.getAll<T>(cacheKeys.values)
            val missingEntityIds = entityIds.filter { /* ... 캐시에 없는 ID 필터링 ... */ }

            if (missingEntityIds.isEmpty()) { // 모두 캐시 히트
                return entityIds.associateWith { cachedResults[cacheKeys[it]] }
            }

            // 2. 캐시 미스된 ID들 DB 조회 (Repository 사용)
            val repository = statsRepositoryRegistry.getRepository<T>(statsType)
            val dbResults = repository.findByBaseDateAndEntityIds(baseDate, missingEntityIds)
            val dbResultsMap = dbResults.associateBy { it.entityId }

            // 3. DB 조회 결과 캐싱 (일괄 저장)
            val toCache = dbResults.associate { doc -> cacheKeys[doc.entityId]!! to doc }
            statsBulkCacheManager.putAll(toCache)

            // 4. 캐시 + DB 결과 병합하여 반환
            return entityIds.associateWith { entityId ->
                cachedResults[cacheKeys[entityId]] ?: dbResultsMap[entityId]
            }
        }
        // ... (findLatestStats, findLatestStatsByEntityIds 등 유사 패턴)
    }
    ```

* **이점:** 이 설계는 복잡한 통계 쿼리를 Read 시점에 수행하는 대신, 미리 계산된 결과를 저장함으로써 조회 성능을 크게 향상시킵니다. 각 통계 문서는 해당 엔티티와 시점에 대한 거의 모든 정보를 담고 있어, 클라이언트 또는 API 계층에서의 추가적인 데이터 조합 부담을 줄여줍니다.

#### 2.2.2. 커뮤니티 Read Model (Redis)

* **목표 및 특징:** 게시글, 댓글 등 커뮤니티 데이터는 빈번한 조회와 빠른 응답 속도가 중요합니다. 이를 위해 인메모리 데이터 저장소인 **Redis**를 사용합니다.
* **데이터 구조:**
    * **ID 목록 캐시 (Sorted Set):** 최신순, 카테고리별, 랭킹별 게시글/댓글 ID 목록을 Sorted Set으로 관리합니다. Score로는 주로 생성 타임스탬프나 랭킹 점수를 사용하여 정렬 및 페이징(Offset, Cursor)을 효율적으로 처리합니다. (`RedisBoardIdListRepository`, `RedisCommentIdListRepository`)
    * **개별 엔티티 캐시 (String/JSON):** 각 게시글/댓글의 상세 내용은 ID를 키로 하여 JSON 문자열 형태로 저장합니다. (`RedisBoardDetailRepository`, `RedisCommentDetailRepository`)
    * **카운터 (String/Integer):** 게시글/댓글 수 등 단순 카운터는 별도의 키로 관리합니다. (`RedisBoardCountRepository`, `RedisCommentCountRepository`)
    * **조회:** 목록 조회 시 ID 목록 캐시에서 ID들을 가져온 후, 해당 ID들을 사용하여 개별 엔티티 캐시에서 상세 정보를 조회하여 조합합니다. (`CommunityReadServiceImpl`의 `WorkspaceDetailsWithCache` 등)
* **업데이트 방식:**
    * Kafka로부터 수신된 이벤트를 기반으로 `CommunityEventHandlerVerLua`가 Redis 데이터를 업데이트합니다.
    * **Redis Lua 스크립트:** 데이터 업데이트의 **원자성**을 보장하고 **네트워크 호출을 최소화**하기 위해 Lua 스크립트를 사용합니다. 예를 들어, 댓글 생성 시 댓글 상세 정보 저장, 게시글 댓글 목록(Sorted Set) 업데이트, 게시글 댓글 수(String) 증가, 게시글 상세 정보(JSON) 내 댓글 수 업데이트 등의 여러 작업을 하나의 스크립트로 처리합니다. (`ReadSideLuaScriptConfig`, `RedisCommunityEventUpdateRepository`)
    * **Timestamp Check:** Lua 스크립트 내에서 **이벤트 타임스탬프**를 비교하여 최신 이벤트만 반영함으로써 **멱등성**을 확보하고 이벤트 순서 역전 문제를 방지합니다.

    ```lua
    -- Lua 스크립트 예시 (applyCommentCreationScript 부분 발췌)
    -- KEYS[5]: commentEventTsKey, KEYS[7]: boardEventTsKey
    -- ARGV[5]: eventTs

    local commentEventTsKey = KEYS[5]
    local eventTs = tonumber(ARGV[5])
    local currentTs = tonumber(redis.call('HGET', commentEventTsKey, 'ts') or '0')

    -- 타임스탬프 비교: 현재 저장된 값보다 이전 이벤트면 Skip (0 반환)
    if currentTs >= eventTs then return 0 end

    -- ... (댓글 상세 저장, 목록 추가, 카운터 증가 로직) ...

    -- 게시글 상세 정보 업데이트 (댓글 수 변경) - 게시글 타임스탬프도 확인
    if ARGV[8] ~= '' and ARGV[8] ~= nil then -- updatedBoardJson 존재 시
        local boardEventTsKey = KEYS[7]
        local boardCurrentTs = tonumber(redis.call('HGET', boardEventTsKey, 'ts') or '0')
        if eventTs > boardCurrentTs then -- 댓글 이벤트가 게시글보다 최신일 때만
            redis.call('SET', KEYS[6], ARGV[8]) -- 게시글 상세 업데이트
            redis.call('HSET', boardEventTsKey, 'ts', eventTs) -- 게시글 TS 업데이트
            redis.call('EXPIRE', boardEventTsKey, tonumber(ARGV[7]))
        end
    end

    -- 댓글 이벤트 타임스탬프 업데이트 및 TTL 설정
    redis.call('HSET', commentEventTsKey, 'ts', eventTs)
    redis.call('EXPIRE', commentEventTsKey, tonumber(ARGV[7]))

    return 1 -- Success
    ```

### 2.3. 이벤트 소싱 (Event Sourcing with Kafka)

데이터 변경이 발생할 때마다 상태를 직접 수정하는 대신, 변경 사항을 **이벤트**로 정의하고 이를 순차적으로 저장 및 발행합니다. Kafka를 메시지 브로커로 사용하여 Command 모델과 Read 모델 간의 데이터를 동기화합니다.

#### 2.3.1. 이벤트 발행 안정성: Outbox Pattern

Command 모델의 트랜잭션 내에서 데이터 변경과 이벤트 발행을 원자적으로 처리하기 위해 Outbox 패턴을 적용했습니다.

1.  **이벤트 생성 및 임시 저장:** Command 처리 로직 내에서 `OutboxEventPublisher`를 통해 이벤트를 생성합니다. 생성된 이벤트는 `Outbox` 테이블에 임시 저장됩니다. 이 저장은 주 데이터 변경과 동일한 트랜잭션 내에서 이루어집니다 (`@TransactionalEventListener(phase = TransactionPhase.BEFORE_COMMIT)`).
2.  **즉시 발행 시도 (비동기):** 주 트랜잭션이 성공적으로 커밋된 후(`@TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)`), `OutboxMessageRelay`는 저장된 Outbox 이벤트를 즉시 Kafka로 발행하려고 시도합니다 (코루틴 사용).
3.  **발행 성공 시 Outbox 삭제:** Kafka 발행이 성공하면 해당 `Outbox` 레코드는 테이블에서 삭제됩니다.
4.  **발행 실패 시 스케줄러 처리:** 즉시 발행에 실패하거나 (예: Kafka 일시적 오류, 타임아웃), 애플리케이션이 중간에 종료된 경우 `Outbox` 레코드는 테이블에 남아있게 됩니다.
5.  **스케줄러 기반 재처리:** `OutboxMessageRelay`의 스케줄러(`@Scheduled`)가 주기적으로 `Outbox` 테이블을 확인하여 미처리된 이벤트를 찾아 `OutboxProcessor`를 통해 재발행을 시도합니다.
6.  **최종 실패 시 DLQ 처리:** `OutboxProcessor`는 설정된 최대 횟수(`maxRetryCount`)만큼 재시도 후에도 실패하면, 해당 이벤트를 Dead Letter Queue (DLQ)로 전송하고 `Outbox` 레코드를 삭제합니다.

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

#### 2.3.2. 이벤트 소비 및 처리 (Retry, DLQ)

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

#### 2.3.3. Dead Letter Queue (DLQ) 처리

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

## 3. 결과

* **성능 향상:** CQRS 아키텍처와 각 Read Model에 최적화된 저장소(MongoDB, Redis) 및 데이터 구조(사전 집계된 문서, 캐시)를 통해, 읽기 중심의 서비스 환경에서 복잡한 **통계 조회 요청에 평균 100ms 이내**의 응답 속도를 달성했습니다.
* **안정적인 대용량 처리:** Redis 캐시 전략으로 **10만 건 이상의 게시글·댓글 데이터**를 안정적으로 처리하며 빠른 조회 성능을 제공합니다. MongoDB의 사전 집계된 문서는 복잡한 통계 데이터 조회 성능을 보장합니다.
* **데이터 정합성 및 신뢰성:** Kafka 기반 이벤트 소싱, Outbox 패턴, 재시도/DLQ 로직은 시스템 전반의 **데이터 정합성**과 **이벤트 전달 신뢰성**을 보장합니다. 특히 Read Model 업데이트 시 Lua 스크립트와 타임스탬프 검증을 통해 **멱등성**을 확보하고 데이터 불일치 가능성을 최소화했습니다.

## 4. 참고 사항

* 본 문서는 제공된 코드를 기반으로 작성되었으며, Command 모델의 구체적인 구현 내용은 포함되지 않았습니다.
* MongoDB 버킷 패턴은 명시적인 코드로 확인되진 않았으나, 통계 문서 구조 자체가 미리 집계/가공된 데이터를 담는 형태로 설계되어 유사한 성능 최적화 효과를 목표로 합니다.