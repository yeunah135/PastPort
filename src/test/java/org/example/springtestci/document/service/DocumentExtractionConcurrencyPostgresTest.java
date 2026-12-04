package org.example.springtestci.document.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.example.springtestci.common.error.CommonException;
import org.example.springtestci.common.error.ErrorCode;
import org.example.springtestci.document.ai.DocumentFactExtractor;
import org.example.springtestci.document.dto.ExtractionCreateRequest;
import org.example.springtestci.document.entity.DocumentType;
import org.example.springtestci.document.repository.DocumentExtractionRepository;
import org.example.springtestci.document.repository.DocumentRepository;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.invocation.InvocationOnMock;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

/**
 * 같은 문서에 추출 요청이 동시에 들어올 때 PostgreSQL에서 몇 건이 만들어지는지 확인한다.
 *
 * <p>{@code DocumentExtractionService.request}는 제품 행, 문서 행 순서로 잠근다. 잠금별 효과를 보려고 시험 대역으로 잠금을 하나씩 빼며
 * 비교한다(운영 코드는 바꾸지 않는다). 활성 추출 확인과 저장 사이의 경합을 드러내려고 확인 직후 {@code DOC_RACE_DELAY_MS}(기본 100ms)만큼 지연을
 * 넣으며, 모든 조합에 똑같이 적용한다.
 *
 * <p>실행 환경 변수는 {@code DocumentDeletePostgresTest}와 같다. 설정이 없으면 건너뛴다.
 */
@EnabledIfEnvironmentVariable(named = "DOC_LOCK_TEST_ENABLED", matches = "true")
@SpringBootTest(
    properties = {
      "app.features.chat-api.enabled=false",
      "spring.flyway.enabled=false",
      "spring.datasource.driver-class-name=org.postgresql.Driver",
      "spring.datasource.hikari.maximum-pool-size=20",
      "spring.jpa.hibernate.ddl-auto=none"
    })
class DocumentExtractionConcurrencyPostgresTest {

  private static final String SCHEMA = "doc_race_" + UUID.randomUUID().toString().replace("-", "");
  private static final long OWNER_ID = 1L;
  private static final int CONCURRENT_REQUESTS = 10;
  private static final int ROUNDS = 20;
  private static final long DELAY_MS =
      Long.parseLong(System.getenv().getOrDefault("DOC_RACE_DELAY_MS", "100"));

  private static DataSource adminDataSource;

  @Autowired private DocumentExtractionService service;
  @Autowired private JdbcTemplate jdbcTemplate;

  @MockitoSpyBean private ProductOwnerReader productOwnerReader;
  @MockitoSpyBean private DocumentRepository documentRepository;
  @MockitoSpyBean private DocumentExtractionRepository extractionRepository;
  @MockitoBean private DocumentFactExtractor extractor;
  @MockitoBean private DocumentExtractionProcessor processor;

  enum Locks {
    PRODUCT_AND_DOCUMENT(true, true),
    PRODUCT_ONLY(true, false),
    DOCUMENT_ONLY(false, true),
    NONE(false, false);

    private final boolean product;
    private final boolean document;

    Locks(boolean product, boolean document) {
      this.product = product;
      this.document = document;
    }
  }

  @DynamicPropertySource
  static void configureDatabase(DynamicPropertyRegistry registry) {
    String url = requiredEnvironment("DOC_LOCK_TEST_DB_URL");
    String user = requiredEnvironment("DOC_LOCK_TEST_DB_USER");
    String password = requiredEnvironment("DOC_LOCK_TEST_DB_PASSWORD");
    adminDataSource = new DriverManagerDataSource(url, user, password);
    new JdbcTemplate(adminDataSource).execute("create schema " + SCHEMA);

    String schemaUrl = url + (url.contains("?") ? "&" : "?") + "currentSchema=" + SCHEMA;
    // DocumentDeletePostgresTest와 같은 이유로 V2026110201까지만 적용한다.
    Flyway.configure()
        .dataSource(new DriverManagerDataSource(schemaUrl, user, password))
        .locations("classpath:db/migration")
        .target("2026110201")
        .load()
        .migrate();
    // 문서 엔티티가 쓰는 표시 이름 컬럼(V2026110403)만 따로 추가한다.
    new JdbcTemplate(new DriverManagerDataSource(schemaUrl, user, password))
        .execute("alter table documents add column if not exists display_name varchar(50)");

    registry.add("spring.datasource.url", () -> schemaUrl);
    registry.add("spring.datasource.username", () -> user);
    registry.add("spring.datasource.password", () -> password);
  }

  @AfterAll
  static void tearDownDatabase() {
    if (adminDataSource != null) {
      new JdbcTemplate(adminDataSource).execute("drop schema " + SCHEMA + " cascade");
    }
  }

  @BeforeEach
  void stubExtractor() {
    when(extractor.modelName()).thenReturn("test-model");
  }

  @ParameterizedTest
  @EnumSource(Locks.class)
  void concurrentRequestsForOneDocument(Locks locks) throws Exception {
    configureLocks(locks);
    delayAfterActiveCheck();

    List<Integer> createdPerRound = new ArrayList<>();
    int rejected = 0;
    for (int round = 0; round < ROUNDS; round++) {
      long documentId = insertProductAndDocument();
      rejected += requestConcurrently(documentId);
      createdPerRound.add(
          jdbcTemplate.queryForObject(
              "select count(*) from document_extractions where document_id = ?",
              Integer.class,
              documentId));
    }

    int created = createdPerRound.stream().mapToInt(Integer::intValue).sum();
    System.out.printf(
        "[RACE] locks=%s delayMs=%d rounds=%d requestsPerRound=%d created=%d rejected=%d"
            + " duplicatedRounds=%d perRound=%s%n",
        locks,
        DELAY_MS,
        ROUNDS,
        CONCURRENT_REQUESTS,
        created,
        rejected,
        createdPerRound.stream().filter(count -> count > 1).count(),
        createdPerRound);

    assertThat(created + rejected).isEqualTo(ROUNDS * CONCURRENT_REQUESTS);
    if (locks.product || locks.document) {
      assertThat(createdPerRound).containsOnly(1);
    } else if (DELAY_MS > 0) {
      assertThat(createdPerRound).anyMatch(count -> count > 1);
    }
  }

  private void configureLocks(Locks locks) {
    if (!locks.product) {
      doAnswer(invocation -> productOwnerReader.findOwnerId(invocation.getArgument(0)))
          .when(productOwnerReader)
          .lockOwnerId(anyLong());
    }
    if (!locks.document) {
      doAnswer(invocation -> documentRepository.findById(invocation.getArgument(0)))
          .when(documentRepository)
          .findByIdForUpdate(anyLong());
    }
  }

  private void delayAfterActiveCheck() {
    doAnswer(
            invocation -> {
              Object exists = callReal(extractionRepository, invocation);
              Thread.sleep(DELAY_MS);
              return exists;
            })
        .when(extractionRepository)
        .existsByDocumentIdAndStatusIn(anyLong(), any());
  }

  /** spy의 기본 응답은 실제 저장소 호출이다. JPA 저장소는 인터페이스 프록시라 callRealMethod 대신 이 방식을 쓴다. */
  private static Object callReal(Object spy, InvocationOnMock invocation) throws Throwable {
    return mockingDetails(spy).getMockCreationSettings().getDefaultAnswer().answer(invocation);
  }

  /** 모든 스레드를 같은 시점에 출발시키고, 활성 추출 때문에 거절된 요청 수를 돌려준다. */
  private int requestConcurrently(long documentId) throws Exception {
    ExtractionCreateRequest request =
        new ExtractionCreateRequest(true, "v1", DocumentType.values()[0]);
    CountDownLatch ready = new CountDownLatch(CONCURRENT_REQUESTS);
    CountDownLatch start = new CountDownLatch(1);
    ExecutorService pool = Executors.newFixedThreadPool(CONCURRENT_REQUESTS);
    try {
      List<Future<Boolean>> results = new ArrayList<>();
      for (int i = 0; i < CONCURRENT_REQUESTS; i++) {
        results.add(
            pool.submit(
                () -> {
                  ready.countDown();
                  start.await();
                  try {
                    service.request(documentId, OWNER_ID, request);
                    return false;
                  } catch (CommonException exception) {
                    if (exception.errorCode() != ErrorCode.DOCUMENT_EXTRACTION_ACTIVE) {
                      throw exception;
                    }
                    return true;
                  }
                }));
      }
      assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
      start.countDown();
      int rejected = 0;
      for (Future<Boolean> result : results) {
        if (result.get(60, TimeUnit.SECONDS)) {
          rejected++;
        }
      }
      return rejected;
    } finally {
      pool.shutdownNow();
    }
  }

  private long insertProductAndDocument() {
    String unique = UUID.randomUUID().toString().replace("-", "");
    Long productId =
        jdbcTemplate.queryForObject(
            "insert into products (category, manufacturer, manufacturer_normalized, model_name,"
                + " serial_number_fingerprint, title, owner_id, serial_number_ciphertext)"
                + " values ('LAPTOP', 'test', 'test', 'test', ?, 'test', ?, 'test') returning id",
            Long.class,
            unique,
            OWNER_ID);
    return jdbcTemplate.queryForObject(
        "insert into documents (product_id, uploader_id, object_key, content_type, byte_size,"
            + " mask_confirmed_at) values (?, ?, ?, 'image/png', 10, now()) returning id",
        Long.class,
        productId,
        OWNER_ID,
        "documents/" + unique + ".png");
  }

  private static String requiredEnvironment(String name) {
    String value = System.getenv(name);
    if (value == null || value.isBlank()) {
      throw new IllegalStateException(name + " is required");
    }
    return value;
  }
}
