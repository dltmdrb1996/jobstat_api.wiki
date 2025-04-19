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
* **Read Model (통계):** MongoDB, 사전 집계/가공된 문서 구조 (Pre-aggregated Documents)
* **Read Model (커뮤니티):** Redis (ID 목록 캐시 + 개별 엔티티 캐시), Lua Script
* **언어/프레임워크:** Kotlin, Spring Boot

## 2. 아키텍처 설계

### 2.1. CQRS (Command Query Responsibility Segregation)

* **Command Model:** 데이터 변경(생성, 수정, 삭제) 요청을 처리합니다. RDBMS(예: PostgreSQL)를 사용하여 데이터의 일관성과 트랜잭션을 보장합니다. (Command 모델 관련 코드는 제공되지 않았습니다.)
* **Read Model:** 데이터 조회 요청을 처리합니다. 읽기 성능에 최적화된 별도의 데이터 저장소를 사용합니다. 목적에 따라 MongoDB와 Redis를 사용합니다.

### 2.2. Read Model 설계

#### 2.2.1. 통계 Read Model (MongoDB)

* **목표 및 특징:**
    * 스크래핑으로 수집된 원본 데이터는 구조가 복잡하며, 서비스에서 필요한 다양한 통계 정보(평균, 분포, 추세 등)를 제공하기 위해 실시간 집계 시 성능 저하가 예상되었습니다.
    * 통계 정보는 정확성이 매우 중요하며, 다양한 기준으로 집계된 결과를 빠르게 조회해야 합니다.
    * 이를 해결하기 위해 **MongoDB**를 통계 Read Model의 저장소로 선택했습니다. MongoDB의 유연한 문서 구조는 복잡한 통계 데이터를 표현하기에 적합합니다.
    * 핵심 전략은 조회 시점에 필요한 형태로 **미리 계산되고 가공된 통계 데이터를 MongoDB 문서 형태로 저장**하는 것입니다. 이는 조회 시점에 복잡한 계산이나 집계를 수행할 필요 없이 저장된 문서를 바로 읽어 성능을 극대화하기 위함입니다. (설계 초기 언급된 "버킷 패턴"은 이러한 사전 집계 및 문서 구조 설계를 통해 조회 성능을 최적화하려는 목표를 반영합니다.)

* **데이터 구조 (`*StatsDocument`):**
    * 각 통계 유형(기술 스택, 직무, 산업 등)별로 별도의 컬렉션(`skill_stats_monthly`, `company_stats_monthly` 등)을 사용합니다.
    * 각 문서는 특정 엔티티(`entityId`, 예: 스킬 ID)와 특정 기준 시점(`baseDate`, 예: "202501")에 대한 **집계된 통계 정보 스냅샷**을 나타냅니다. (`BaseStatsDocument` 상속)
    * 문서 내에는 기본적인 통계 수치(`stats` 필드: 공고 수, 평균 연봉, 성장률 등) 뿐만 아니라, 다양한 차원(경력, 회사 규모, 산업 등)으로 **미리 집계된 분포 데이터**가 리스트 또는 중첩된 문서 형태로 저장됩니다.
        * **예시 (`SkillStatsDocument`):**
            * `stats`: 해당 스킬의 전반적인 통계 (평균 연봉, 공고 수, 성장률 등)
            * `experienceLevels`: 경력 구간별 공고 수, 평균 연봉 분포
            * `companySizeDistribution`: 회사 규모별 분포
            * `industryDistribution`: 산업별 분포
            * `rankings`: 다양한 기준(급여, 수요 등)에 따른 해당 스킬의 랭킹 정보 (`RankingInfo` 포함)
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

* **랭킹 데이터:** 상세 통계 문서(`*StatsDocument`) 내 `rankings` 필드 외에도, 전체 순위 목록 등은 별도의 `*RankingsDocument` 컬렉션 (예: `skill_salary_rankings`)에 페이지 단위로 저장되어 관리됩니다. (`BaseRankingDocument` 상속) 이를 통해 특정 랭킹 페이지를 효율적으로 조회할 수 있습니다.

    ```kotlin
    // file: com/example/jobstat/statistics_read/rankings/document/SkillSalaryRankingsDocument.kt
    @Document(collection = "skill_salary_rankings")
    class SkillSalaryRankingsDocument(
        // ... (공통 필드: id, page, baseDate, period)
        @Field("metrics") override val metrics: SkillSalaryMetrics, // 해당 랭킹 페이지/타입에 대한 메타 정보
        @Field("rankings") override val rankings: List<SkillSalaryRankingEntry>, // 해당 페이지 랭킹 목록
    ) : SimpleRankingDocument<SkillSalaryRankingsDocument.SkillSalaryRankingEntry>(/* ... */) {
        // ... (중첩된 데이터 클래스 정의)
    }
    ```

* **조회 방식:**
    * 통계 데이터 조회는 `StatsAnalysisService`를 통해 이루어집니다.
    * 서비스는 `StatsType`을 기반으로 `StatsRepositoryRegistry`에서 적절한 MongoDB Repository (`StatsMongoRepository` 구현체)를 찾아 사용합니다.
    * **Cache-Aside 패턴 적용:** 캐시(`StatsBulkCacheManager`)를 먼저 조회하고, 없으면 MongoDB Repository를 통해 조회 후 캐시에 저장합니다.

    ```kotlin
    // file: com/example/jobstat/statistics_read/stats/service/StatsAnalysisServiceImpl.kt
    @Service
    class StatsAnalysisServiceImpl(
        private val statsRepositoryRegistry: StatsRepositoryRegistry, // Repository 관리
        private val statsBulkCacheManager: StatsBulkCacheManager, // 캐시 관리
    ) : StatsAnalysisService {

        // 단일 엔티티, 특정 시점 통계 조회 (캐시 우선)
        override fun <T : BaseStatsDocument> findStatsByEntityIdAndBaseDate(
            statsType: StatsType, baseDate: BaseDate, entityId: Long
        ): T? {
            val cacheKey = statsBulkCacheManager.createCacheKey(baseDate, statsType, entityId)
            // 1. 캐시 조회
            val cached = statsBulkCacheManager.get<T>(cacheKey)
            if (cached != null) {
                log.trace("Cache hit for stats by date: {}", cacheKey)
                return cached
            }

            // 2. 캐시 미스 시 DB 조회 (Repository 사용)
            log.trace("Cache miss for stats by date: {}. Fetching from DB.", cacheKey)
            val repository = statsRepositoryRegistry.getRepository<T>(statsType)
            val result = repository.findByEntityIdAndBaseDate(entityId, baseDate)

            // 3. 조회 결과 캐싱
            if (result != null) {
                log.trace("Caching stats by date: {}", cacheKey)
                statsBulkCacheManager.put(cacheKey, result)
            }
            return result
        }

        // 다중 엔티티, 특정 시점 통계 조회 (캐시 우선, 벌크 처리)
        override fun <T : BaseStatsDocument> findStatsByEntityIdsAndBaseDate(
            statsType: StatsType, baseDate: BaseDate, entityIds: List<Long>
        ): Map<Long, T?> {
            if (entityIds.isEmpty()) return emptyMap()

            // 1. 대상 entityId들에 대한 캐시 키 목록 생성
            val cacheKeys = entityIds.associateWith { entityId ->
                statsBulkCacheManager.createCacheKey(baseDate, statsType, entityId)
            }

            // 2. Redis 등 캐시 저장소에서 키 목록으로 일괄 조회 시도
            val cachedResults: Map<String, T?> = statsBulkCacheManager.getAll<T>(cacheKeys.values)

            // 3. 캐시에서 찾지 못한(miss) entityId 목록 추출
            val missingEntityIds = entityIds.filter { entityId ->
                cacheKeys[entityId] !in cachedResults
            }

            // 4. 캐시 미스가 없다면, 바로 결과 반환
            if (missingEntityIds.isEmpty()) {
                log.debug("Bulk cache hit for all {} entities (type: {}, date: {})", entityIds.size, statsType, baseDate)
                // 캐시 결과(Map<CacheKey, T>)를 Map<EntityId, T> 형태로 변환
                return entityIds.associateWith { entityId -> cachedResults[cacheKeys[entityId]] }
            }

            // 5. 캐시 미스 발생 시, 해당 ID들로 MongoDB에서 조회
            log.debug("Bulk cache miss for {} entities (type: {}, date: {}). Fetching from DB.", missingEntityIds.size, statsType, baseDate)
            val repository = statsRepositoryRegistry.getRepository<T>(statsType) // 적절한 Repository 선택
            val dbResults = repository.findByBaseDateAndEntityIds(baseDate, missingEntityIds) // MongoDB 조회
            val dbResultsMap = dbResults.associateBy { it.entityId } // EntityId를 키로 하는 Map 생성

            // 6. DB에서 조회한 결과를 캐시에 저장 (다음 요청 시 캐시 히트 위함)
            val toCache = dbResults.associate { doc -> cacheKeys[doc.entityId]!! to doc }
            if (toCache.isNotEmpty()) {
                 log.debug("Caching {} results from DB (type: {}, date: {})", toCache.size, statsType, baseDate)
                 statsBulkCacheManager.putAll(toCache) // 캐시에 일괄 저장
            }

            // 7. 캐시 결과와 DB 결과를 합쳐서 최종 결과(Map<EntityId, T>) 반환
            return entityIds.associateWith { entityId ->
                cachedResults[cacheKeys[entityId]] // 캐시에 있으면 캐시 값 사용
                    ?: dbResultsMap[entityId] // 없으면 DB 조회 값 사용 (DB에도 없으면 null)
            }
        }
        // ... (findLatestStats, findLatestStatsByEntityIds 등 유사 패턴)
    }
    ```

* **이점:** 이 설계는 복잡한 통계 쿼리를 Read 시점에 수행하는 대신, 미리 계산된 결과를 저장함으로써 조회 성능을 크게 향상시킵니다. 각 통계 문서는 해당 엔티티와 시점에 대한 거의 모든 정보를 담고 있어, 클라이언트 또는 API 계층에서의 추가적인 데이터 조합 부담을 줄여줍니다.

#### 2.2.2. 커뮤니티 Read Model (Redis)

* **목표 및 특징:** 게시글, 댓글 등 커뮤니티 데이터는 빈번한 조회와 빠른 응답 속도가 중요합니다. 이를 위해 인메모리 데이터 저장소인 **Redis**를 사용합니다.
* **데이터 구조 및 캐싱 전략:**
    * **ID 목록 캐시 (Sorted Set):** 최신순, 카테고리별, 랭킹별 게시글/댓글 ID 목록을 Sorted Set으로 관리합니다. Score로는 주로 생성 타임스탬프나 랭킹 점수를 사용하여 정렬 및 페이징(Offset, Cursor)을 효율적으로 처리합니다. (`RedisBoardIdListRepository`, `RedisCommentIdListRepository`)
    * **개별 엔티티 캐시 (String/JSON):** 각 게시글/댓글의 상세 내용은 ID를 키로 하여 JSON 문자열 형태로 저장합니다. (`RedisBoardDetailRepository`, `RedisCommentDetailRepository`)
    * **카운터 (String/Integer):** 게시글/댓글 수 등 단순 카운터는 별도의 키로 관리합니다. (`RedisBoardCountRepository`, `RedisCommentCountRepository`)
    * **분리 관리 이유:** ID 목록과 개별 엔티티 캐시를 분리함으로써 캐시 효율을 높입니다. 예를 들어, 목록의 순서만 변경될 경우(새 글 추가 등) ID 목록(Sorted Set)만 업데이트하고, 개별 엔티티 캐시는 그대로 유지할 수 있습니다. 반대로 게시글 내용만 수정될 경우 해당 엔티티 캐시만 업데이트하면 됩니다. 이는 불필요한 캐시 무효화 및 재구성을 줄여줍니다.
    * **조회 시 조합:** 목록 조회 요청 시, 먼저 ID 목록 캐시(Sorted Set)에서 페이지에 해당하는 ID들을 조회합니다. 그 다음, 조회된 ID들을 사용하여 개별 엔티티 캐시(String/JSON)에서 각 ID에 해당하는 상세 데이터를 조회(MGET 등 활용)하여 최종 응답 데이터를 조합합니다. 이 과정에서 캐시 미스가 발생하면 아래 설명된 Fallback 로직이 동작합니다.

    ```kotlin
    // file: com/example/jobstat/community_read/service/CommunityReadServiceImpl.kt
    @Service
    class CommunityReadServiceImpl(/* ... Repositories, Clients 주입 ... */) : CommunityReadService {
        // ... (다른 메소드들)

        // 커서 기반 게시글 목록 조회 + Fallback (캐시 조합 예시)
        override fun getLatestBoardsByCursor(lastBoardId: Long?, limit: Long): List<BoardReadModel> =
            getItemsWithFallbackInternal( // 조회 및 Fallback 로직 공통화
                // 1. ID 목록 캐시(Sorted Set) 조회 함수 전달
                readFromCache = { boardIdListRepository.readAllByTimeByCursor(lastBoardId, limit) },
                // 2. 캐시 미스 또는 부족 시 실행될 Fallback ID 조회 함수 전달
                fetchFromDb = { cachedIds ->
                    val effectiveLastId = cachedIds.lastOrNull() ?: lastBoardId
                    log.debug("최신 게시글 커서 폴백, command 서버에서 ID {} 이후 조회", effectiveLastId)
                    fetchLatestBoardIdsAfter(effectiveLastId, limit.toInt()) // BoardClient 사용
                },
                // 3. 최종 ID 목록으로 개별 엔티티 캐시/DB 조회 함수 전달
                fetchDetails = ::getBoardByIdsWithFetch,
                limit = limit,
                logMessage = "최신 게시글 커서 (LastID: $lastBoardId, Limit: $limit)",
            )

        // ID 목록 + 개별 엔티티 조회 및 캐시/Fallback 처리 공통 로직
        private fun <T : Any> getItemsWithFallbackInternal(
            readFromCache: () -> List<Long>, // ID 목록 캐시 읽기 함수
            fetchFromDb: (cachedIds: List<Long>) -> List<Long>, // Fallback ID 목록 읽기 함수
            fetchDetails: (List<Long>) -> List<T>, // 최종 ID로 상세 정보 조회 함수
            limit: Long,
            logMessage: String,
        ): List<T> {
            // 1. ID 목록 캐시 읽기 시도
            val idsFromCache = readFromCache()
            val limitInt = limit.toInt()

            // 2. 캐시된 ID 수가 요청 limit 보다 적으면 Fallback 실행
            if (idsFromCache.size < limitInt) {
                log.debug("$logMessage: 캐시 미스 또는 불충분 ({}/{}), 폴백 실행", idsFromCache.size, limitInt)
                // 3. Fallback ID 목록 조회 (캐시 결과 전달하여 중복 방지 가능)
                val idsFromDb = fetchFromDb(idsFromCache)
                // 4. 캐시 결과와 DB 결과 병합, 중복 제거 및 최종 limit 적용
                val mergedIds = (idsFromCache + idsFromDb).distinct().take(limitInt)

                if (mergedIds.isEmpty()) return emptyList() // 최종 ID 없으면 빈 리스트

                // 5. 병합된 ID 목록으로 상세 정보 조회 (내부적으로 개별 엔티티 캐시 우선 조회)
                log.debug("$logMessage: 병합된 ID {}개 상세 정보 조회", mergedIds.size)
                return fetchDetails(mergedIds)
            } else { // 6. 캐시된 ID 수가 충분하면 바로 상세 정보 조회
                if (idsFromCache.isEmpty()) return emptyList()
                log.debug("$logMessage: 캐시 히트 ({}), 상세 정보 조회", idsFromCache.size)
                return fetchDetails(idsFromCache)
            }
        }

        // 여러 상세 정보 조회 및 캐싱 공통 로직 (ID -> 개별 엔티티 캐시/DB 조회)
        private fun <T : Any> fetchDetailsWithCache(
             ids: List<Long>, findInCache: (List<Long>) -> Map<Long, T>,
             fetchFromSource: (List<Long>) -> List<T>?, saveToCache: (List<T>, Long) -> Unit,
             idExtractor: (T) -> Long, entityName: String
        ): List<T> { /* ... 위 MongoDB 섹션의 코드와 동일 ... */ }

        // ... (getPageWithFallbackInternal - 오프셋 기반 처리)
    }
    ```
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
    if currentTs >= eventTs then return 0 end -- Skip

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

Command 모델의 트랜잭션 내에서 데이터 변경과 이벤트 발행을 원자적으로 처리하기 위해 Outbox 패턴을 적용했습니다. Outbox 테이블을 사용하여 이벤트 발행 실패 시에도 데이터 유실 없이 안정적으로 재처리 및 전달을 보장합니다.

**흐름:**

1.  **이벤트 생성 및 임시 저장 (`BEFORE_COMMIT`):** Command 로직에서 `OutboxEventPublisher` 호출 -> 이벤트 객체 생성 및 직렬화 -> `Outbox` 엔티티 생성 -> `ApplicationEventPublisher.publishEvent(outbox)` 호출 -> `OutboxMessageRelay`의 `saveOutboxOnEvent` 리스너가 트랜잭션 커밋 전에 `Outbox` 레코드를 DB에 저장.
2.  **즉시 발행 시도 (`AFTER_COMMIT`):** 트랜잭션 커밋 성공 후 -> `OutboxMessageRelay`의 `publishEventAsync` 리스너가 코루틴을 통해 `publishEventExecute` 실행 -> Kafka로 메시지 발행 시도.
3.  **성공 시 삭제:** Kafka 발행 성공 -> `Outbox` 레코드 삭제.
4.  **실패 또는 지연:** Kafka 발행 실패/타임아웃 또는 애플리케이션 종료 -> `Outbox` 레코드 유지됨.
5.  **스케줄러 재처리:** `OutboxMessageRelay`의 `@Scheduled` 메소드(`publishPendingEvents`) 실행 -> 미처리 `Outbox` 레코드 조회 -> `OutboxProcessor.processOutboxItem` 호출.
6.  **최종 실패 및 DLQ:** `OutboxProcessor` 내 재시도 로직(`retryEventExecute`, `processFailedAttempt`) 실행 -> 최대 재시도 횟수(`maxRetryCount`) 도달 시 `attemptDltSendAndUpdateStatus` 실행 -> DLT로 메시지 발행 시도 -> DLT 발행 성공 시 `Outbox` 레코드 삭제, 실패 시 Outbox 레코드 유지 (수동 처리 필요).

**관련 코드:**

* **이벤트 발행 요청:** `OutboxEventPublisher`
    ```kotlin
    // file: com/example/jobstat/core/event/outbox/OutboxEventPublisher.kt
    @Component
    class OutboxEventPublisher(/* ... */) { /* ... */ }
    ```
* **Outbox 저장 및 발행/재처리 릴레이:** `OutboxMessageRelay`
    ```kotlin
    // file: com/example/jobstat/core/event/outbox/OutboxMessageRelay.kt
    @Component
    class OutboxMessageRelay(/* ... */) : DisposableBean {
        @TransactionalEventListener(phase = TransactionPhase.BEFORE_COMMIT)
        fun saveOutboxOnEvent(outbox: Outbox) { /* ... */ }

        @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
        fun publishEventAsync(outbox: Outbox) { /* ... */ }

        private suspend fun publishEventExecute(outbox: Outbox) { /* ... */ }

        @Scheduled(/* ... */)
        fun publishPendingEvents() { /* ... */ }
        /* ... */
    }
    ```
* **Outbox 재시도 및 DLT 처리:** `OutboxProcessor`
    ```kotlin
    // file: com/example/jobstat/core/event/outbox/OutboxProcessor.kt
    @Component
    class OutboxProcessor(/* ... */) {
        @Transactional
        fun processOutboxItem(outbox: Outbox) { /* ... */ }
        private fun retryEventExecute(outbox: Outbox) { /* ... */ }
        private fun processFailedAttempt(outbox: Outbox, errorMessage: String) { /* ... */ }
        private fun attemptDltSendAndUpdateStatus(outbox: Outbox, finalRetryCount: Int, errorMessage: String) { /* ... */ }
        /* ... */
    }
    ```

#### 2.3.2. 이벤트 소비 및 처리 (Retry, DLQ)

* **컨슈머 추상화 (`AbstractEventConsumer`):** Kafka 메시지 수신, JSON 역직렬화, `EventHandlerRegistry`를 통한 핸들러 위임, 기본 오류 로깅 및 예외 전파 등 공통 로직을 처리합니다. 이를 통해 각 컨슈머 구현체의 중복 코드를 줄이고 일관성을 유지합니다.

    ```kotlin
    // file: com/example/jobstat/core/event/consumer/AbstractEventConsumer.kt
    abstract class AbstractEventConsumer {
        protected val log by lazy { LoggerFactory.getLogger(this::class.java) }
        @Autowired protected lateinit var handlerRegistry: EventHandlerRegistry
        @Autowired protected lateinit var dataSerializer: DataSerializer

        // ... (getSupportedEventTypes)

        protected fun consumeEvent(jsonEvent: String, ack: Acknowledgment) {
            lateinit var event: Event<*>
            try {
                // 1. JSON 문자열 파싱 및 Event 객체 변환
                try {
                    event = Event.fromJson(jsonEvent, dataSerializer)
                    log.debug("[{}] 이벤트 파싱 성공: eventId=${event.eventId}, type=${event.type}", this::class.simpleName)
                } catch (e: Exception) {
                    log.error("[${this::class.simpleName}] 이벤트 파싱 중 예외 발생 (기타): rawJson=${jsonEvent.take(500)}, error=${e.message}. 메시지 재시도/DLT 처리 예정.", e)
                    throw e // 파싱 실패 시 재시도/DLT 위해 예외 전파
                }

                val eventType = event.type
                val eventId = event.eventId
                log.info("[${this::class.simpleName}] 이벤트 수신 및 파싱 완료: eventId=$eventId, type=$eventType, topic=${eventType.topic}")

                // 2. EventHandlerRegistry 를 통해 핸들러에 처리 위임
                try {
                    log.info("[${this::class.simpleName}}] 이벤트 처리 시작: eventId=$eventId, type=$eventType, payloadType=${event.payload::class.simpleName}")
                    handlerRegistry.processEvent(event)
                    log.info("[${this::class.simpleName}] 이벤트 처리 성공: eventId=$eventId, type=$eventType.")
                } catch (e: Exception) {
                     log.error("[${this::class.simpleName}] 이벤트 처리 중 오류 발생 (재시도/DLT 처리 예정): eventId=$eventId, type=$eventType, error=${e.message}")
                     log.debug("[${this::class.simpleName}] eventId=$eventId 예외 스택 트레이스: ", e)
                     throw e // 핸들러 내부 예외도 전파
                }

                // 3. 성공 시 Kafka 메시지 Acknowledge
                ack.acknowledge()
                log.info("[${this::class.simpleName}] Kafka 메시지 수동 Acknowledge 완료: eventId=$eventId, type=$eventType")

            } catch (e: Exception) {
                // 핸들러 처리 중 예외 발생 시 Ack 미수행 (재시도/DLT 처리 위함)
                log.warn("[${this::class.simpleName}] consumeEvent 처리 중 예외 발생하여 Ack 미수행 (재시도/DLT 처리 예정). Error: {}", e.message)
                log.error("[${this::class.simpleName}] 최종 예외를 Kafka 리스너 컨테이너로 전파합니다.", e)
                throw e // 예외 전파 -> @RetryableTopic 이 처리
            }
        }
    }
    ```
* **구체적인 컨슈머 구현:** `CommunityReadEventConsumer`, `CommunityCommandEventConsumer` 등은 `AbstractEventConsumer`를 상속받아 특정 토픽과 그룹 ID를 정의하고, `@KafkaListener` 및 `@RetryableTopic` 애노테이션을 설정합니다. 실제 메시지 처리 로직은 `AbstractEventConsumer`의 `consumeEvent` 메소드를 호출하여 재사용합니다. `@RetryableTopic`은 처리 중 예외 발생 시 설정된 횟수만큼 재시도하고, 최종 실패 시 자동으로 DLT로 메시지를 보냅니다.

    ```kotlin
    // file: com/example/jobstat/community_read/event/CommunityReadEventConsumer.kt
    @Component
    class CommunityReadEventConsumer : AbstractEventConsumer() { // 추상 클래스 상속
        // ... (topic, groupId 설정)

        @RetryableTopic(
            attempts = "\${kafka.consumer.community-read.retry.attempts:3}", // 재시도 횟수
            backoff = Backoff(/* ... 지연 시간, 배수 설정 ... */),
            dltTopicSuffix = "\${kafka.consumer.common.dlt-suffix:.DLT}", // DLT 토픽 접미사
            autoCreateTopics = "\${kafka.consumer.common.auto-create-dlt:false}", // DLT 토픽 자동 생성 여부
        )
        @KafkaListener(/* ... 토픽, 그룹 ID, 컨테이너 팩토리 설정 ... */)
        fun receiveEvent(event: String, ack: Acknowledgment) {
            // 부모 클래스의 공통 로직 호출
            super.consumeEvent(event, ack)
        }
    }
    ```
* **핸들러 레지스트리 및 위임:** `EventHandlerRegistry`는 Spring 컨텍스트에서 `EventHandlingUseCase` 구현체들을 찾아 `EventType`을 기준으로 맵에 등록합니다. 컨슈머로부터 `Event` 객체를 받아 적절한 핸들러(`execute` 메소드)를 호출합니다. 실패 시 예외를 다시 던져 컨슈머 레벨에서 재시도 또는 DLT 처리가 가능하게 합니다.

    ```kotlin
    // file: com/example/jobstat/core/event/consumer/EventHandlerRegistry.kt
    @Component
    class EventHandlerRegistry(private val handlers: List<EventHandlingUseCase<*, *, *>>) : EventHandlerRegistryService {
        private val handlerMap: MutableMap<EventType, MutableList<EventHandlingUseCase<*, *, *>>> = mutableMapOf()

        @PostConstruct // Bean 초기화 시 핸들러 등록
        fun init() {
            log.info("이벤트 핸들러 레지스트리 초기화 시작: 총 ${handlers.size}개 핸들러 검색됨")
            handlers.forEach { handler -> registerHandler(handler) }
            logRegisteredHandlers() // 등록된 핸들러 정보 로깅
        }

        private fun registerHandler(handler: EventHandlingUseCase<*, *, *>) { /* ... Map에 등록 ... */ }
        override fun getHandlersForEventType(eventType: EventType): List<EventHandlingUseCase<*, *, *>> { /* ... Map에서 조회 ... */ }
        override fun getSupportedEventTypes(): Set<EventType> = handlerMap.keys

        fun processEvent(event: Event<out EventPayload>) {
            val eventType = event.type
            val eventId = event.eventId
            val targetHandlers = getHandlersForEventType(eventType) // 해당 이벤트 타입의 핸들러 목록 조회

            log.info("이벤트 처리 위임 시작: eventId=$eventId, type=$eventType, 등록된 핸들러=${targetHandlers.size}개")
            if (targetHandlers.isEmpty()) {
                log.warn("처리 위임 단계에서 이벤트 타입 ${eventType}에 대한 핸들러를 찾을 수 없음: eventId=$eventId")
                return
            }

            targetHandlers.forEach { handler -> // 모든 등록된 핸들러 순차 실행
                val handlerName = handler.javaClass.simpleName
                log.info("핸들러 실행 시도: eventId=$eventId, type=$eventType, handler=$handlerName")
                try {
                    handler.invoke(event) // 핸들러 실행 (execute 메소드 호출)
                    log.info("핸들러 실행 성공: eventId=$eventId, handler=$handlerName")
                } catch (e: Exception) {
                    log.error("핸들러 실행 실패: eventId=$eventId, handler=$handlerName. 예외 전파됨.", e)
                    throw e // 예외 발생 시 다시 던짐 -> AbstractEventConsumer -> @RetryableTopic
                }
            }
        }
        // ... (logRegisteredHandlers)
    }
    ```
* **멱등성:** Read Model 업데이트 로직(특히 Redis Lua 스크립트 사용 부분)에서 이벤트 타임스탬프 비교 등을 통해 동일 이벤트가 중복 처리되거나 순서가 뒤바뀌어 처리되는 것을 방지합니다.

#### 2.3.3. Dead Letter Queue (DLQ) 처리

이벤트 기반 시스템에서는 다양한 이유로 메시지 처리가 실패할 수 있습니다. 일시적인 오류는 재시도를 통해 해결될 수 있지만, 지속적으로 실패하는 메시지는 시스템 전체의 흐름을 방해하지 않도록 별도로 처리해야 합니다. 이를 위해 Dead Letter Queue (DLQ) 메커니즘을 구현했습니다.

**실패 시나리오 및 DLQ 전송:**

1.  **Outbox 이벤트 발행 실패:**
    * `OutboxProcessor`가 Outbox 테이블의 이벤트를 Kafka로 발행하려 시도했으나, 설정된 최대 횟수(`maxRetryCount`)만큼 재시도해도 실패한 경우.
    * 이때 `OutboxProcessor`는 해당 이벤트를 원본 토픽 이름에 `.DLT` 접미사가 붙은 Dead Letter Topic으로 **직접 발행**합니다.
    * 발행 시, 실패 원인 추적을 위해 **커스텀 Kafka 헤더**(`CustomDltHeaders`: `X-Failure-Source`, `X-Retry-Count`, `X-Last-Error`)에 실패 관련 정보(출처='OUTBOX_PUBLISHER', 재시도 횟수, 마지막 오류 메시지)를 포함시킵니다.

2.  **이벤트 소비/처리 실패:**
    * Kafka 컨슈머(`CommunityReadEventConsumer`, `CommunityCommandEventConsumer` 등)가 메시지를 정상적으로 수신했지만, 이벤트 핸들러(`EventHandlingUseCase` 구현체)에서 비즈니스 로직 처리 중 예외가 발생하여 최종적으로 처리에 실패한 경우.
    * `@RetryableTopic` 설정에 따라 Spring Kafka가 자동으로 설정된 횟수만큼 메시지 처리를 재시도합니다.
    * 재시도 횟수를 모두 소진해도 처리에 실패하면, Spring Kafka는 해당 메시지를 **자동으로 Dead Letter Topic으로 라우팅**합니다.
    * 이때 Spring Kafka는 실패 관련 정보(예외 클래스명, 메시지, 스택 트레이스 등)를 **표준 Kafka 헤더**(`KafkaHeaders`)에 포함시킵니다.

**DLT 메시지 처리 (`DLTConsumer`):**

* `DLTConsumer`는 `.*\\.DLT` 토픽 패턴을 사용하여 **모든 Dead Letter Topic을 구독**합니다. DLT로 들어오는 모든 실패 메시지는 이 컨슈머를 통해 처리됩니다.
* 수신된 DLT 메시지의 헤더를 분석하여 실패의 원인이 Outbox 발행 실패인지, 아니면 이벤트 소비/처리 실패인지 **구분**합니다.
    * `CustomDltHeaders.X_FAILURE_SOURCE` 헤더 존재 여부로 Outbox 발행 실패를 식별합니다.
* 각 실패 유형에 맞는 헤더(커스텀 헤더 또는 표준 Kafka 헤더)에서 오류 정보, 재시도 횟수(Outbox 실패 시), 원본 이벤트 ID 및 타입 등을 추출합니다.
* 추출된 정보와 원본 메시지 페이로드를 `DeadLetterTopicEvent` 엔티티에 담아 RDBMS의 `dead_letter_topic` 테이블에 **영구 저장**합니다. (`DeadLetterTopicRepository` 사용)
* DB 저장에 성공하면 Kafka 메시지를 Acknowledge 하여 DLT에서 해당 메시지를 제거합니다. DB 저장 실패 시 Ack 하지 않아 재처리를 유도합니다 (단, 지속적인 DB 저장 실패는 별도 모니터링 및 조치가 필요).

**DLT 저장 목적:**

* **실패 분석:** 저장된 실패 메시지들을 분석하여 특정 이벤트 타입이나 처리 로직에서 반복적으로 발생하는 문제의 원인을 파악할 수 있습니다.
* **수동 복구/재처리:** 오류 원인이 해결된 후, 필요한 경우 저장된 DLT 이벤트를 기반으로 수동으로 데이터를 복구하거나 재처리 로직을 수행할 수 있습니다.
* **모니터링 및 알림:** `dead_letter_topic` 테이블의 데이터 증가 추이를 모니터링하여 시스템 오류 발생 시 조기에 인지하고 대응할 수 있습니다.

**관련 코드:**

**DLT 컨슈머 상세 로직:** `DLTConsumer`
```kotlin
// file: com/example/jobstat/core/event/dlt/DLTConsumer.kt
@Component
class DLTConsumer(
    private val deadLetterTopicRepository: DeadLetterTopicRepository,
    private val objectMapper: ObjectMapper,
) {
    private val log = LoggerFactory.getLogger(this::class.java)

    companion object {
        private const val SUBSCRIBER_FAILURE_SOURCE = "KAFKA_CONSUMER" // 소비자 실패 시 기본 소스명
        private const val UNKNOWN_EVENT_TYPE = "unknown"
        private const val DEFAULT_EVENT_ID_PREFIX = "unknown-dlt-"
    }

    @KafkaListener(
        topicPattern = ".*\\.DLT", // 모든 .DLT 토픽 구독
        groupId = "\${dlt.consumer.group-id:dlt-persistence-group}",
        containerFactory = "kafkaListenerContainerFactory",
    )
    fun processDltMessage(record: ConsumerRecord<String, String>, ack: Acknowledgment) {
        val headers = record.headers()
        val originalPayload = record.value()
        val kafkaKey = record.key()
        // DLT 메시지 헤더에서 원본 토픽 정보 추출 시도
        val originalTopic = getHeaderAsString(headers, KafkaHeaders.ORIGINAL_TOPIC)
            ?: getHeaderAsString(headers, KafkaHeaders.DLT_ORIGINAL_TOPIC) ?: "unknown"

        log.info("DLT 메시지 수신: originalTopic=$originalTopic, key=<span class="math-inline">kafkaKey, partition\=</span>{record.partition()}, offset=${record.offset()}")

        try {
            // 실패 출처 확인: OutboxProcessor가 넣은 커스텀 헤더 확인
            val failureSource = getHeaderAsString(headers, CustomDltHeaders.X_FAILURE_SOURCE)
            val isOutboxFailure = failureSource != null

            log.info(
                "DLT 메시지 출처: ${if (isOutboxFailure) "Outbox 발행 실패" else "구독/핸들링 실패"} (Header: ${CustomDltHeaders.X_FAILURE_SOURCE}=$failureSource)"
            )

            var retryCount: Int = -1 // 기본값 -1
            var lastError: String = "N/A" // 기본값 N/A
            // 이벤트 페이로드에서 eventId, eventType 추출 (실패 시 fallback)
            val (eventId, eventType) = extractEventMetadata(originalPayload, kafkaKey ?: DEFAULT_EVENT_ID_PREFIX + System.currentTimeMillis())

            if (isOutboxFailure) {
                // Outbox 발행 실패: OutboxProcessor가 추가한 커스텀 헤더에서 정보 추출
                log.info("Outbox 발행 실패 정보 추출 중...")
                retryCount = getHeaderAsString(headers, CustomDltHeaders.X_RETRY_COUNT)?.toIntOrNull() ?: -1
                lastError = getHeaderAsString(headers, CustomDltHeaders.X_LAST_ERROR) ?: "N/A"
            } else {
                // 구독/핸들링 실패: Spring Kafka가 추가한 표준 헤더에서 정보 추출
                log.info("구독/핸들링 실패 정보 추출 중...")
                val exceptionMessage = getHeaderAsString(headers, KafkaHeaders.EXCEPTION_MESSAGE) ?: "N/A"
                val stacktraceStr = getHeaderAsString(headers, KafkaHeaders.EXCEPTION_STACKTRACE)
                val rootCauseFqcn = getHeaderAsString(headers, KafkaHeaders.EXCEPTION_CAUSE_FQCN)
                    ?: getHeaderAsString(headers, KafkaHeaders.EXCEPTION_FQCN)

                // 오류 정보 요약 (예: 메시지, 원인 클래스, 첫 앱 관련 스택 라인)
                var essentialInfo = "오류: $exceptionMessage"
                if (rootCauseFqcn != null) essentialInfo += "\n원인: $rootCauseFqcn"
                if (stacktraceStr != null) {
                    val appPackagePrefix = "com.example." // 애플리케이션 패키지 기준
                    val firstAppStackLine = stacktraceStr.lines().find { it.trim().startsWith("at $appPackagePrefix") }
                    if (firstAppStackLine != null) {
                        essentialInfo += "\n위치: ${firstAppStackLine.trim()}"
                    } else { // 앱 스택 못 찾으면 첫 'at' 라인 추정
                        val firstAtLine = stacktraceStr.lines().find { it.trim().startsWith("at ") }
                        if (firstAtLine != null) essentialInfo += "\n위치(추정): ${firstAtLine.trim()}"
                    }
                }
                lastError = essentialInfo.take(500) // DB 저장을 위해 길이 제한
                log.info("추출된 오류 정보: $lastError")
                // 구독 실패는 Spring Kafka RetryableTopic에서 처리하므로 DLTConsumer 단계에서는 retryCount 없음
            }

            // DeadLetterTopicEvent 엔티티 생성 및 DB 저장
            val dltEvent = createAndSaveDltEvent(
                eventId = eventId,
                eventType = eventType,
                retryCount = retryCount,
                failureSource = failureSource ?: SUBSCRIBER_FAILURE_SOURCE, // Outbox 실패 아니면 Consumer 실패로 간주
                lastError = lastError,
                payload = originalPayload,
            )

            log.info("DLT 메시지를 DB에 성공적으로 저장: originalTopic=$originalTopic, eventId=<span class="math-inline">eventId, failureSource\=</span>{dltEvent.failureSource}, dbId=${dltEvent.id}")
            ack.acknowledge() // DB 저장 성공 후 Ack
        } catch (e: Exception) {
            log.error("치명적 오류: DLT 메시지를 DB에 저장 실패! 수동 조치 필요. originalTopic=$originalTopic, key=<span class="math-inline">kafkaKey, error\=</span>{e.message}", e)
            // Ack 하지 않아 Kafka 브로커가 메시지를 다시 전달하도록 함 (설정에 따라 동작)
            // 중요: DB 저장 자체가 계속 실패하면 무한 재처리 루프에 빠질 수 있으므로 모니터링 필수
        }
    }

    private fun extractEventMetadata(payload: String, fallbackEventId: String): Pair<String, String> {
        var eventId = fallbackEventId
        var eventType = UNKNOWN_EVENT_TYPE
        try {
            // 페이로드가 JSON 형태일 것으로 가정하고 파싱 시도
            val jsonNode = objectMapper.readTree(payload)
            eventId = jsonNode.path("eventId").asText(fallbackEventId)
            eventType = jsonNode.path("type").asText(UNKNOWN_EVENT_TYPE)
            if (eventId.isBlank()) eventId = fallbackEventId
            if (eventType.isBlank()) eventType = UNKNOWN_EVENT_TYPE
        } catch (e: Exception) {
            log.error("DLT 페이로드 JSON에서 eventId/eventType 파싱 실패 (Fallback 사용): ${e.message}")
        }
        return Pair(eventId, eventType)
    }

    private fun createAndSaveDltEvent(/* ... */): DeadLetterTopicEvent {
         val dltEvent = DeadLetterTopicEvent.create(/* ... */)
         return deadLetterTopicRepository.save(dltEvent) // Repository를 통해 DB에 저장
    }

    private fun getHeaderAsString(headers: Headers, headerName: String): String? =
        headers.lastHeader(headerName)?.value()?.toString(StandardCharsets.UTF_8)
}

## 3. 결과

* **성능 향상:** CQRS 아키텍처와 각 Read Model에 최적화된 저장소(MongoDB, Redis) 및 데이터 구조(사전 집계된 문서, 캐시)를 통해, 읽기 중심의 서비스 환경에서 복잡한 **통계 조회 요청에 평균 100ms 이내**의 응답 속도를 달성했습니다.
* **안정적인 대용량 처리:** Redis 캐시 전략으로 **10만 건 이상의 게시글·댓글 데이터**를 안정적으로 처리하며 빠른 조회 성능을 제공합니다. MongoDB의 사전 집계된 문서는 복잡한 통계 데이터 조회 성능을 보장합니다.
* **데이터 정합성 및 신뢰성:** Kafka 기반 이벤트 소싱, Outbox 패턴, 재시도/DLQ 로직은 시스템 전반의 **데이터 정합성**과 **이벤트 전달 신뢰성**을 보장합니다. 특히 Read Model 업데이트 시 Lua 스크립트와 타임스탬프 검증을 통해 **멱등성**을 확보하고 데이터 불일치 가능성을 최소화했습니다.

## 4. 참고 사항

* 본 문서는 제공된 코드를 기반으로 작성되었으며, Command 모델의 구체적인 구현 내용은 포함되지 않았습니다.
* MongoDB 버킷 패턴은 명시적인 코드로 확인되진 않았으나, 통계 문서 구조 자체가 미리 집계/가공된 데이터를 담는 형태로 설계되어 유사한 성능 최적화 효과를 목표로 합니다.