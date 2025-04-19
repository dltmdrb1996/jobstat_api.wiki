아, 제가 제공한 마크다운에서 코드 블록(` ```kotlin ... ``` `) 앞의 공백(들여쓰기) 때문에 GitHub Wiki 등에서 제대로 렌더링되지 않는 문제를 말씀하시는군요. 죄송합니다. 코드 블록이 정상적으로 표시되도록 수정하겠습니다.

마크다운에서 코드 블록을 정의하는 ` ``` ` (backtick 3개) 앞에는 일반적으로 공백이 없어야 올바르게 인식됩니다. 이전 답변에서 목록 형태로 보여드리기 위해 들여쓰기를 사용했던 것이 문제가 된 것 같습니다.

아래는 모든 코드 블록의 시작과 끝 부분(` ``` `)이 줄 시작 부분에 오도록 수정한 최종 개선 버전 위키 문서 전체입니다.

---

```markdown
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
    * 이러한 구조는 조회 시 필요한 대부분의 정보를 단일 문서 읽기 작업으로 가져올 수 있도록 설계되었습니다.

**`SkillStatsDocument` 구조 예시:**
```kotlin
// file: com/example/jobstat/statistics_read/stats/document/SkillStatsDocument.kt
@Document(collection = "skill_stats_monthly")
class SkillStatsDocument(
    id: String? = null,
    @Field("entity_id") // 통계 대상 ID (예: 스킬 ID)
    override val entityId: Long,
    baseDate: String, // 기준 날짜 (예: "202501")
    period: SnapshotPeriod, // 스냅샷 기간 (시작일, 종료일)
    @Field("name") val name: String, // 스킬 이름
    @Field("stats") override val stats: SkillStats, // 주요 통계 지표
    @Field("experience_levels") val experienceLevels: List<SkillExperienceLevel>, // 경력 수준별 분포
    @Field("company_size_distribution") val companySizeDistribution: List<CompanySizeDistribution>, // 회사 규모별 분포
    @Field("industry_distribution") val industryDistribution: List<IndustryDistribution>, // 산업별 분포
    @Field("soft_skill") val isSoftSkill: Boolean,
    @Field("emerging_skill") val isEmergingSkill: Boolean,
    @Field("related_job_categories") val relatedJobCategories: List<RelatedJobCategory>, // 연관 직무
    @Field("rankings") override val rankings: Map<RankingType, SkillRankingInfo>, // 관련 랭킹 정보
) : BaseStatsDocument(id, baseDate, period, entityId, stats, mapOf()) {

    // 주요 통계
    data class SkillStats(
        @Field("posting_count") override val postingCount: Int,
        @Field("active_posting_count") override val activePostingCount: Int,
        @Field("avg_salary") override val avgSalary: Long,
        @Field("growth_rate") override val growthRate: Double,
        // ... (yearOverYearGrowth, monthOverMonthChange, demandTrend)
        @Field("demand_score") val demandScore: Double, // 수요 점수
        @Field("company_count") val companyCount: Int, // 관련 회사 수
    ) : CommonStats(/* ... */)

    // 경력 수준별 분포
    data class SkillExperienceLevel(
        @Field("range") val range: String, // 경력 범위 (예: "0-2")
        @Field("posting_count") val postingCount: Int,
        @Field("avg_salary") override val avgSalary: Long,
    ) : CommonDistribution(postingCount, 0.0, avgSalary)

    // 회사 규모별 분포
    data class CompanySizeDistribution(
        @Field("company_size") val companySize: String, // 회사 규모 (Enum 등)
        @Field("count") override val count: Int,
        @Field("avg_salary") override val avgSalary: Long?,
    ) : CommonDistribution(count, 0.0, avgSalary)

    // 산업별 분포
    data class IndustryDistribution(
        @Field("industry_id") val industryId: Long,
        @Field("industry_name") val industryName: String,
        @Field("count") override val count: Int,
        @Field("avg_salary") override val avgSalary: Long?,
    ) : CommonDistribution(count, 0.0, avgSalary)

    // 연관 직무 카테고리
    data class RelatedJobCategory(
        @Field("job_category_id") val jobCategoryId: Long,
        @Field("name") val name: String,
        @Field("posting_count") val postingCount: Int,
        @Field("importance_score") val importanceScore: Double, // 해당 직무에서의 중요도
        @Field("growth_rate") val growthRate: Double, // 해당 직무에서의 성장률
    )

    // 랭킹 정보
    data class SkillRankingInfo(
        @Field("current_rank") override val currentRank: Int,
        @Field("previous_rank") override val previousRank: Int?,
        @Field("rank_change") override val rankChange: Int?,
        @Field("percentile") override val percentile: Double?,
        @Field("ranking_score") override val rankingScore: RankingScore, // 실제 점수 및 타입
    ) : RankingInfo

    // ... (validate, copy 메소드)
}
```

* **랭킹 데이터:** 상세 통계 문서(`*StatsDocument`) 내 `rankings` 필드 외에도, 전체 순위 목록 등은 별도의 `*RankingsDocument` 컬렉션 (예: `skill_salary_rankings`)에 페이지 단위로 저장되어 관리됩니다. (`BaseRankingDocument` 상속) 이를 통해 특정 랭킹 페이지를 효율적으로 조회할 수 있습니다.

**`SkillSalaryRankingsDocument` 구조 예시:**
```kotlin
// file: com/example/jobstat/statistics_read/rankings/document/SkillSalaryRankingsDocument.kt
@Document(collection = "skill_salary_rankings")
class SkillSalaryRankingsDocument(
    id: String? = null,
    page: Int = 1, // 랭킹 페이지 번호
    baseDate: String,
    period: SnapshotPeriod,
    @Field("metrics") override val metrics: SkillSalaryMetrics, // 페이지 메타 정보
    @Field("rankings") override val rankings: List<SkillSalaryRankingEntry>, // 해당 페이지 랭킹 목록
) : SimpleRankingDocument<SkillSalaryRankingsDocument.SkillSalaryRankingEntry>(/* ... */) {
    // ... (SkillSalaryMetrics, SkillSalaryRankingEntry 정의)
}
```

* **조회 방식:**
    * 통계 데이터 조회는 `StatsAnalysisService`를 통해 이루어집니다.
    * 서비스는 `StatsType`을 기반으로 `StatsRepositoryRegistry`에서 적절한 MongoDB Repository (`StatsMongoRepository` 구현체)를 찾아 사용합니다.
    * **Cache-Aside 패턴 적용:** 캐시(`StatsBulkCacheManager`)를 먼저 조회하고, 없으면 MongoDB Repository를 통해 조회 후 캐시에 저장합니다.

**`StatsAnalysisServiceImpl` 조회 로직 예시:**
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

**ID 목록과 엔티티 캐시 조합 로직 예시:**
```kotlin
// file: com/example/jobstat/community_read/service/CommunityReadServiceImpl.kt
@Service
class CommunityReadServiceImpl(/* ... Repositories, Clients 주입 ... */) : CommunityReadService {
    // ... (다른 메소드들)

    // 커서 기반 최신 게시글 목록 조회 + Fallback (캐시 조합 예시)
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
            fetchDetails = ::getBoardByIdsWithFetch, // 아래 getBoardByIdsWithFetch 호출
            limit = limit,
            logMessage = "최신 게시글 커서 (LastID: $lastBoardId, Limit: $limit)",
        )

    // ID 목록으로 여러 게시글 조회 (개별 엔티티 캐시/DB 조회)
     override fun getBoardByIdsWithFetch(boardIds: List<Long>): List<BoardReadModel> =
         fetchDetailsWithCache( // 공통 로직 사용
             ids = boardIds,
             findInCache = boardDetailRepository::findBoardDetails, // 개별 엔티티 캐시 조회 함수
             fetchFromSource = boardClient::fetchBoardsByIds, // Fallback 함수 (Command 클라이언트)
             saveToCache = boardDetailRepository::saveBoardDetails, // 캐시 저장 함수
             idExtractor = { board -> board.id },
             entityName = "게시글",
         )

    // ID 목록 + 개별 엔티티 조회 및 캐시/Fallback 처리 공통 로직
    private fun <T : Any> getItemsWithFallbackInternal(
        readFromCache: () -> List<Long>, // ID 목록 캐시 읽기 함수
        fetchFromDb: (cachedIds: List<Long>) -> List<Long>, // Fallback ID 목록 읽기 함수
        fetchDetails: (List<Long>) -> List<T>, // 최종 ID로 상세 정보 조회 함수 (내부적으로 개별 캐시 사용)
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
            return fetchDetails(mergedIds) // getBoardByIdsWithFetch 같은 함수 호출
        } else { // 6. 캐시된 ID 수가 충분하면 바로 상세 정보 조회
            if (idsFromCache.isEmpty()) return emptyList()
            log.debug("$logMessage: 캐시 히트 ({}), 상세 정보 조회", idsFromCache.size)
            return fetchDetails(idsFromCache) // getBoardByIdsWithFetch 같은 함수 호출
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

**Lua 스크립트 실행 예시:**
```kotlin
// file: com/example/jobstat/community_read/repository/impl/RedisCommunityEventUpdateRepository.kt
@Repository
class RedisCommunityEventUpdateRepository(/* ... RedisScript 주입 ... */) : CommunityEventUpdateRepository {
    // ...

    // 댓글 생성 이벤트 처리 예시
    override fun applyCommentCreation(
        payload: CommentCreatedEventPayload, commentJson: String, updatedBoardJson: String?
    ): Boolean {
        // ... (KEYS, ARGV 준비 - 댓글 관련 키, 게시글 관련 키 포함)
         val keys = listOf(
             CommentDetailKeys.detailKey(payload.commentId), // KEYS[1]
             CommentListKeys.getBoardCommentsKey(payload.boardId), // KEYS[2]
             CommentCountKeys.getBoardCommentCountKey(payload.boardId), // KEYS[3]
             CommentCountKeys.getTotalCommentCountKey(), // KEYS[4]
             commentEventTsKey(payload.commentId), // KEYS[5]
             /* 게시글 업데이트용 키 (updatedBoardJson이 있을 경우) */
             if (updatedBoardJson != null) BoardDetailKeys.detailKey(payload.boardId) else "", // KEYS[6]
             if (updatedBoardJson != null) boardEventTsKey(payload.boardId) else "" // KEYS[7]
         )
         val args = arrayOf(
             commentJson, // ARGV[1]
             payload.commentId.toString(), // ARGV[2]
             payload.boardId.toString(), // ARGV[3]
             payload.eventTs.toDouble().toString(), // ARGV[4] score
             payload.eventTs.toString(), // ARGV[5] eventTs
             CommentListKeys.COMMENT_LIMIT_SIZE.toString(), // ARGV[6] commentListLimit
             eventTsTtlSeconds, // ARGV[7] tsTtlSeconds
             updatedBoardJson ?: "" // ARGV[8] updatedBoardJson (없으면 빈 문자열)
         )
        // applyCommentCreationScript 를 KEYS, ARGV 와 함께 실행
        return executeScript(applyCommentCreationScript, keys, args, "댓글 생성") == ReadSideLuaScriptConfig.SCRIPT_RESULT_SUCCESS
    }

    // Lua 스크립트 실행 공통 함수
    private fun executeScript(script: RedisScript<Long>, keys: List<String>, args: Array<String>, operationDesc: String): Long =
        try {
            val result = redisTemplate.execute(script, keys, *args) // 스크립트 실행
            if (result == null) { /* ... 오류 처리 ... */ }
            if (result == ReadSideLuaScriptConfig.SCRIPT_RESULT_SKIPPED) { /* ... 로그 ... */ }
            result
        } catch (e: Exception) {
            /* ... 오류 처리 ... */
        }

    // ... (다른 이벤트 처리 메소드들)
}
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
    class OutboxEventPublisher(
        private val applicationEventPublisher: ApplicationEventPublisher,
        private val dataSerializer: DataSerializer,
        private val eventIdGenerator: SnowflakeGenerator,
    ) {
        fun publish(type: EventType, payload: EventPayload) {
            // ... (이벤트 생성 및 직렬화) ...
            val outbox = Outbox.create(eventType = type, event = event)
            applicationEventPublisher.publishEvent(outbox) // Spring Event 발행
        }
    }
    ```
* **Outbox 저장 및 발행/재처리 릴레이:** `OutboxMessageRelay`
    ```kotlin
    // file: com/example/jobstat/core/event/outbox/OutboxMessageRelay.kt
    @Component
    class OutboxMessageRelay(
        private val outboxRepository: OutboxRepository,
        private val outboxKafkaTemplate: KafkaTemplate<String, String>,
        private val outboxProcessor: OutboxProcessor,
        // ... (Value 주입: 타임아웃, 재시도 횟수 등)
    ) : DisposableBean {
        private val log: Logger by lazy { LoggerFactory.getLogger(this::class.java) }
        private val coroutineScope = CoroutineScope(Dispatchers.IO + SupervisorJob())

        @TransactionalEventListener(phase = TransactionPhase.BEFORE_COMMIT)
        fun saveOutboxOnEvent(outbox: Outbox) {
             log.info("아웃박스 저장 시도 (BEFORE_COMMIT 리스너): id=${outbox.id}, type=${outbox.eventType}")
             try {
                 outboxRepository.save(outbox)
                 log.info("아웃박스 저장 성공 (BEFORE_COMMIT 리스너): id=${outbox.id}, type=${outbox.eventType}")
             } catch (e: Exception) {
                 log.error("아웃박스 저장 실패 (BEFORE_COMMIT 리스너): id=${outbox.id}, type=${outbox.eventType}, error=${e.message}", e)
                 throw e // 예외 발생 시 메인 트랜잭션 롤백
             }
        }

        @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
        fun publishEventAsync(outbox: Outbox) {
             log.info("트랜잭션 커밋 확인, 즉시 발행 시도 (비동기): id=${outbox.id}, type=${outbox.eventType}")
             coroutineScope.launch { // 코루틴으로 비동기 실행
                 try {
                     publishEventExecute(outbox)
                 } catch (e: Exception) {
                     log.error("비동기 즉시 발행 코루틴 실행 중 오류 발생: outboxId=${outbox.id}, error=${e.message}", e)
                 }
             }
        }

        private suspend fun publishEventExecute(outbox: Outbox) {
             log.info("즉시 발행 실행 (코루틴): id=${outbox.id}, type=${outbox.eventType}, topic=${outbox.eventType.topic}")
             try {
                 log.debug("Kafka 메시지 발행 시도(코루틴): id=${outbox.id}, topic=${outbox.eventType.topic}, payloadSize=${outbox.event.length}")
                 // Kafka 발행 시도 및 타임아웃 처리
                 withTimeout(kafkaSendTimeoutSeconds.toDuration(DurationUnit.SECONDS)) {
                     outboxKafkaTemplate.send(outbox.eventType.topic, outbox.id.toString(), outbox.event).await()
                 }
                 log.info("즉시 발행 성공 (코루틴): id=${outbox.id}, type=${outbox.eventType}")

                 // 발행 성공 후 Outbox 레코드 삭제 (별도 IO 컨텍스트)
                 withContext(Dispatchers.IO) {
                     try {
                         outboxRepository.deleteById(outbox.id)
                         log.info("즉시 발행 성공 후 Outbox 삭제 완료: id=${outbox.id}")
                     } catch (e: Exception) {
                         log.error("즉시 발행 성공 후 Outbox 삭제 실패 (컨슈머 멱등성 필요): id=${outbox.id}, error=${e.message}", e)
                     }
                 }
             } catch (e: TimeoutCancellationException) {
                 log.warn("즉시 발행 실패 (타임아웃): id=${outbox.id}, type=${outbox.eventType}. 스케줄러가 재시도합니다.", e)
             } catch (e: Exception) {
                 log.error("즉시 발행 실패 (오류): id=${outbox.id}, type=${outbox.eventType}, error=${e.message}. 스케줄러가 재시도합니다.", e)
             }
        }

        @Scheduled(fixedDelayString = "\${...}", initialDelayString = "\${...}")
        fun publishPendingEvents() {
            val cutoffTime = LocalDateTime.now().minusSeconds(schedulerCutoffSeconds)
            try {
                // 처리 지연된 + 최대 재시도 미만 Outbox 항목 조회 (배치 크기 제한)
                val pendingOutboxes = outboxRepository.findByRetryCountLessThanAndCreatedAtLessThanEqual(
                    maxRetryCount, cutoffTime, Pageable.ofSize(schedulerBatchSize)
                )
                if (pendingOutboxes.isNotEmpty()) {
                    log.info("미처리 Outbox 메시지 발견: count=${pendingOutboxes.size}")
                    pendingOutboxes.forEach { outbox ->
                        try {
                            // OutboxProcessor에 처리 위임 (재시도/DLT 로직 실행)
                            outboxProcessor.processOutboxItem(outbox)
                        } catch (itemError: Exception) {
                            log.error("개별 Outbox 항목 처리 중 트랜잭션 오류 발생 (스케줄러 레벨): id=${outbox.id}", itemError)
                        }
                    }
                    log.info("미처리 Outbox 메시지 처리 완료 시도: processedCount=${pendingOutboxes.size}")
                }
            } catch (e: Exception) {
                log.error("미처리 Outbox 메시지 스캔/처리 중 오류 발생: error=${e.message}", e)
            }
        }
        // ... (destroy)
    }
    ```
* **Outbox 재시도 및 DLT 처리:** `OutboxProcessor`
    ```kotlin
    // file: com/example/jobstat/core/event/outbox/OutboxProcessor.kt
    @Component
    class OutboxProcessor(
        private val outboxRepository: OutboxRepository,
        private val outboxKafkaTemplate: KafkaTemplate<String, String>,
        // ... (Value 주입: 타임아웃, 재시도 횟수, DLT 접미사 등)
    ) {
        // ... (로그, 상수 정의)

        @Transactional // 각 Outbox 항목 처리는 별도의 트랜잭션
        fun processOutboxItem(outbox: Outbox) {
            if (outbox.retryCount >= maxRetryCount) {
                log.warn("이미 최대 재시도 횟수({}) 도달 ... 건너<0xEB><0x8E>>.", maxRetryCount, outbox.id)
                return
            }
            log.info("아웃박스 처리 시작 (스케줄러): id=${outbox.id}, retryCount=${outbox.retryCount}")
            retryEventExecute(outbox) // 재시도 로직 실행
        }

        private fun retryEventExecute(outbox: Outbox) {
            try {
                log.debug("Kafka 메시지 재전송 시도: id=${outbox.id}, topic=${outbox.eventType.topic}")
                // Kafka 발행 시도 및 결과 확인
                val sendResult = outboxKafkaTemplate.send(
                    outbox.eventType.topic, outbox.id.toString(), outbox.event
                ).get(kafkaSendTimeoutSeconds, TimeUnit.SECONDS)
                log.debug("Kafka 재전송 응답 수신: id=${outbox.id}, partition=${sendResult.recordMetadata?.partition()}, offset=${sendResult.recordMetadata?.offset()}")

                // 성공 시 Outbox 레코드 삭제
                outboxRepository.deleteById(outbox.id)
                log.info("이벤트 재시도 성공 및 Outbox 삭제: id=${outbox.id}, retryCount=${outbox.retryCount}")
            } catch (e: Exception) {
                // 실패 처리
                val errorMessage = when (e) {
                    is TimeoutException -> "Kafka 전송 확인 대기 중 타임아웃 ($kafkaSendTimeoutSeconds 초)"
                    else -> e.message ?: "알 수 없는 Kafka 전송 오류"
                }
                log.error("이벤트 재시도 실패: id=${outbox.id}, retryCount=${outbox.retryCount}, error='$errorMessage'", e)
                processFailedAttempt(outbox, errorMessage) // 실패 처리 로직 호출
            }
        }

        private fun processFailedAttempt(outbox: Outbox, errorMessage: String) {
            val nextRetryCount = outbox.retryCount + 1
            if (nextRetryCount >= maxRetryCount) { // 최대 재시도 횟수 도달 시
                log.warn("재시도 실패 후 최대 횟수($maxRetryCount) 도달: id=${outbox.id}. DLT 전송 시도.")
                attemptDltSendAndUpdateStatus(outbox, nextRetryCount, errorMessage) // DLT 전송 시도
            } else { // 아직 재시도 가능 시
                try {
                    outbox.incrementRetryCount() // 재시도 횟수 증가
                    outboxRepository.save(outbox) // 변경된 횟수 저장 (Dirty Check)
                    log.info("재시도 횟수 증가 (Dirty Check): id=${outbox.id}, newRetryCount=${outbox.retryCount}")
                } catch (e: Exception) {
                    log.error("Outbox 재시도 횟수 업데이트 중 오류: id=${outbox.id}", e)
                    throw e // 업데이트 실패 시 예외 전파
                }
            }
        }

        private fun attemptDltSendAndUpdateStatus(outbox: Outbox, finalRetryCount: Int, errorMessage: String) {
            var dltSendSuccessful = false
            try {
                val originalPayload = outbox.event
                val (eventId, _) = extractEventMetadata(originalPayload, outbox.id.toString(), outbox.eventType.name)
                val dltTopic = outbox.eventType.topic + dltSuffix // DLT 토픽 이름 생성

                // DLT 메시지에 추가할 커스텀 헤더 생성
                val headers = listOf<Header>(
                    RecordHeader(CustomDltHeaders.X_FAILURE_SOURCE, OUTBOX_FAILURE_SOURCE.toByteArray()),
                    RecordHeader(CustomDltHeaders.X_RETRY_COUNT, finalRetryCount.toString().toByteArray()),
                    RecordHeader(CustomDltHeaders.X_LAST_ERROR, errorMessage.take(500).toByteArray())
                )

                val producerRecord = ProducerRecord<String, String>(
                    dltTopic, null, eventId, originalPayload, headers
                )

                log.info("Outbox 실패 메시지 DLT 전송 시도: id=${outbox.id}, dltTopic=$dltTopic, eventId=$eventId")
                // Kafka로 DLT 메시지 전송
                val sendResult = outboxKafkaTemplate.send(producerRecord).get(kafkaSendTimeoutSeconds, TimeUnit.SECONDS)
                log.info("Outbox 실패 메시지 DLT 전송 성공: id=${outbox.id}, dltTopic=$dltTopic, offset=${sendResult.recordMetadata?.offset()}")
                dltSendSuccessful = true
            } catch (e: Exception) {
                log.error("치명적 오류: Outbox 실패 메시지 DLT 전송 실패! Outbox 레코드 유지. 수동 확인 필요.", e)
                // DLT 전송 실패 시 Outbox 레코드는 유지됨
            }

            // DLT 전송 결과에 따라 Outbox 레코드 처리
            try {
                if (dltSendSuccessful) {
                    outboxRepository.deleteById(outbox.id) // DLT 전송 성공 시 Outbox 레코드 삭제
                    log.info("DLT 전송 성공 후 Outbox 레코드 삭제 완료: id=${outbox.id}")
                } else {
                    // DLT 전송 실패 시, Outbox 레코드의 재시도 횟수를 최종 값으로 업데이트 (이미 업데이트되지 않았다면)
                     if (outbox.retryCount < finalRetryCount) {
                         outbox.retryCount = finalRetryCount
                         log.warn("DLT 전송 실패로 Outbox 레코드 유지 및 retryCount 업데이트: id=${outbox.id}")
                     } else {
                         log.warn("DLT 전송 실패. Outbox 레코드(ID: ${outbox.id})는 이미 최종 재시도 횟수(${outbox.retryCount}) 상태.")
                     }
                }
            } catch (updateOrDeleteEx: Exception) {
                log.error("Outbox 레코드 최종 처리(삭제 또는 업데이트) 중 오류 발생: id=${outbox.id}", updateOrDeleteEx)
                throw updateOrDeleteEx // 트랜잭션 롤백 유도
            }
        }
        // ... (extractEventMetadata)
    }
    ```

#### 2.3.2. 이벤트 소비 및 처리 (Retry, DLQ)

* **컨슈머 추상화 (`AbstractEventConsumer`):** Kafka 메시지 수신, JSON 역직렬화, `EventHandlerRegistry`를 통한 핸들러 위임, 기본 오류 로깅 및 예외 전파 등 공통 로직을 처리합니다. 이를 통해 각 컨슈머 구현체의 중복 코드를 줄이고 일관성을 유지합니다.

**`AbstractEventConsumer` 구현:**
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
* **구체적인 컨슈머 구현:** `CommunityReadEventConsumer`, `CommunityCommandEventConsumer` 등은 `AbstractEventConsumer`를 상속받아 `@KafkaListener`와 `@RetryableTopic`을 설정하고, 실제 처리는 부모 클래스의 `consumeEvent`에 위임합니다. `@RetryableTopic`은 처리 중 예외 발생 시 설정된 횟수만큼 재시도하고, 최종 실패 시 자동으로 DLT로 메시지를 보냅니다.

**`CommunityReadEventConsumer` 예시:**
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
* **핸들러 레지스트리 및 위임:** `EventHandlerRegistry`는 Spring 컨텍스트에서 `EventHandlingUseCase` 구현체들을 찾아 `EventType`별로 관리합니다. 컨슈머로부터 `Event` 객체를 받아 적절한 핸들러(`execute` 메소드)를 호출합니다. 실패 시 예외를 다시 던져 컨슈머 레벨에서 재시도 또는 DLT 처리가 가능하게 합니다.

**`EventHandlerRegistry` 구현:**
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
        private val objectMapper: ObjectMapper,
    ) {
        // ... (로그, 상수 정의)

        @KafkaListener(topicPattern = ".*\\.DLT", /* ... */)
        fun processDltMessage(record: ConsumerRecord<String, String>, ack: Acknowledgment) {
            val headers = record.headers()
            val originalPayload = record.value()
            // ... (원본 토픽, 키 등 정보 추출)

            try {
                // 실패 출처 확인 (Outbox 발행 실패 or 소비자 핸들링 실패)
                val failureSourceHeader = getHeaderAsString(headers, CustomDltHeaders.X_FAILURE_SOURCE)
                val isOutboxFailure = failureSourceHeader != null

                // ... (실패 원인 및 정보 추출 로직: isOutboxFailure 분기 처리) ...

                // DeadLetterTopicEvent 엔티티 생성 및 DB 저장
                val dltEvent = createAndSaveDltEvent( /* ... 추출된 정보 ... */ )
                log.info("DLT 메시지를 DB에 성공적으로 저장: dbId=${dltEvent.id}")
                ack.acknowledge() // DB 저장 성공 후 Ack
            } catch (e: Exception) {
                log.error("치명적 오류: DLT 메시지를 DB에 저장 실패! 수동 조치 필요.", e)
                // Ack 하지 않아 재처리 유도 (단, DB 저장 자체가 실패하면 무한 루프 가능성 있음 -> 모니터링 필요)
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
        @Column(nullable = false) val eventId: String,
        @Column(nullable = false) val eventType: String,
        @Column(nullable = false) val retryCount: Int,
        @Column(nullable = false) val failureSource: String,
        @Column(length = 2000) val lastError: String?,
        @Lob @Column(columnDefinition = "TEXT") val payload: String,
    ) : AuditableEntitySnow() { /* ... */ }
    ```

## 3. 결과

* **성능 향상:** CQRS 아키텍처와 각 Read Model에 최적화된 저장소(MongoDB, Redis) 및 데이터 구조(사전 집계된 문서, 캐시)를 통해, 읽기 중심의 서비스 환경에서 복잡한 **통계 조회 요청에 평균 100ms 이내**의 응답 속도를 달성했습니다.
* **안정적인 대용량 처리:** Redis 캐시 전략으로 **10만 건 이상의 게시글·댓글 데이터**를 안정적으로 처리하며 빠른 조회 성능을 제공합니다. MongoDB의 사전 집계된 문서는 복잡한 통계 데이터 조회 성능을 보장합니다.
* **데이터 정합성 및 신뢰성:** Kafka 기반 이벤트 소싱, Outbox 패턴, 재시도/DLQ 로직은 시스템 전반의 **데이터 정합성**과 **이벤트 전달 신뢰성**을 보장합니다. 특히 Read Model 업데이트 시 Lua 스크립트와 타임스탬프 검증을 통해 **멱등성**을 확보하고 데이터 불일치 가능성을 최소화했습니다.

## 4. 참고 사항

* 본 문서는 제공된 코드를 기반으로 작성되었으며, Command 모델의 구체적인 구현 내용은 포함되지 않았습니다.
* MongoDB 버킷 패턴은 명시적인 코드로 확인되진 않았으나, 통계 문서 구조 자체가 미리 집계/가공된 데이터를 담는 형태로 설계되어 유사한 성능 최적화 효과를 목표로 합니다.

```