# bol

## What this repo is

This repo holds the S/4 HANA path of BOL as one Maven repo: SAP S/4 data is read over ODP and written to Kafka as Avro records on the table topics.

The root `pom.xml` is the parent pom (`bol-parent`) and lists four modules:

| Directory | Artifact | What it holds |
|---|---|---|
| `bol-common` | `bol-common` | The common library: utilities, the retry annotation, the basic-auth REST configuration, `common.properties` with the Kafka and JCo defaults. Needs no SAP JCo. |
| `bol-adapter` | `bol-adapter` | The ODP connector and load, the producers, services and tasks. |
| `bol-app` | `bol-app` (jar and image) | The application: REST controllers, schedulers, CSV import of S/4 views, operation status, error handling, `Dockerfile` and its compose file. |
| `bol-coverage` | `bol-coverage` | The coverage gate: aggregates the JaCoCo reports of the other modules and checks the checklist ids (`checklist.txt`); no product code or product tests (see "Tests and coverage"). |

The root also holds `tools/licences/` (outside every Maven build: `check-app-libraries.sh`, the check of the app's licence list, see "Third-party licences"), `config/` (the rule files of PMD, Checkstyle and SpotBugs, see "Static analysis reports"), `kafka-topics/` (`create_table_topics.sh`, which creates the table topic of the sample table), `LICENSE`, `NOTICE` and `THIRD-PARTY-NOTICES.md`. The root holds the only Maven wrapper; every module builds from the root.

Loading from SAP R/3 is not part of this repo; it keeps running from the image you already have.

## Prerequisites

- JDK 17. The build checks at `validate`, in every module, that it runs on JDK 17 or newer and Maven 3.9 or newer and that no dependency resolves below the version another dependency asks for (`maven-enforcer-plugin`).
- zsh, for the app licence-list check (`tools/licences/check-app-libraries.sh`, see "Third-party licences").
- The Maven wrapper: the root `./mvnw` is the only wrapper (Maven 3.9.5; the wrapper checks the downloaded distribution against `distributionSha256Sum` in `.mvn/wrapper/maven-wrapper.properties`, so a Maven upgrade changes `distributionUrl` and the sum together). Every module builds from the root, one module with `-pl <module>`; no separate Maven installation is needed.
- The build machine's local Maven repository, or your artifact repository, for the artifacts the build installs: `bol-parent`, `bol-common`, `bol-adapter`, `bol-app` and `bol-coverage`.
- SAP JCo 3.1.7 for `bol-adapter` and `bol-app` (see "SAP JCo"): the Java archive for the build, and SAP's native library for your platform in `bol-app/odp/` for the tests of `bol-app`.
- An image registry for the `bol-app` image.
- Docker, for building the image, for the local stack and for the broker smoke test (see "Broker smoke test").

## Build sequence

Every command in this README starts in the root of the repo, the directory of `mvnw`. On a clean clone the steps run in this order.

1. Install the SAP JCo Java archive into the local Maven repository, once per build machine (details and the alternative in "SAP JCo"):

   ```
   ./mvnw install:install-file -Dfile=<path>/sapjco3.jar -DgroupId=com.sap.conn.jco -DartifactId=com.sap.conn.jco.sapjco3 -Dversion=3.1.7 -Dpackaging=jar
   ```

2. Build and install all four modules and the parent pom in one pass, without tests:

   ```
   ./mvnw clean install -DskipTests
   ```

   This installs `bol-parent`, `bol-common`, `bol-adapter`, `bol-app` and `bol-coverage`. `-DskipTests` leaves the tests to "Tests and coverage"; the test classes are still compiled.

   The build also installs two test-jars. `bol-adapter-<version>-tests.jar` holds the test helpers that the tests of `bol-app` share with those of `bol-adapter` (`GlobalMeterRegistry`, `FixedViewClassType`, `TestTableCatalogs`, `OdpServiceTestAccess`, `SlotTaskFactories`) and nothing else: no other test class, no test resource and no Spring configuration. `bol-app-<version>-tests.jar` holds the replay rig (the test package `com.eadx.bol.odptokafka.app.replay`, see "SAP-side Replay") and the shared test helpers that the `replay-rig` execution in `bol-app/pom.xml` lists, and no test resource. The test-jars are installed with `-DskipTests` too, not with `-Dmaven.test.skip=true`, which compiles no test classes.

3. For `bol-app`: put SAP's native library in place, build and push the image.

   ```
   cp <path>/libsapjco3.so bol-app/odp/libsapjco3.so
   docker build --platform linux/amd64 -t <registry>/bol-app:<tag> bol-app
   docker push <registry>/bol-app:<tag>
   ```

   The image is built by `bol-app/Dockerfile` from the executable jar of step 2, `bol-app/target/bol-app-1.0.1-exec.jar` (classifier `exec`); `bol-app-1.0.1.jar` beside it is the plain library jar. `bol-app/.dockerignore` sends only `target/bol-app-*.jar` and `odp/libsapjco3.so` to the Docker daemon as build context.

   Every `-pl bol-app` command that compiles tests (in "Tests and coverage", "Broker smoke test", "Measurements", "SAP JCo", "Running the application locally" and "SAP-side Replay") takes the shared test helpers from the `bol-adapter` test-jar that step 2 installed, so run step 2 from the same checkout first: a test-jar left by an older install gives `bol-app` old helpers.

   The image starts from `eclipse-temurin:17-jre-jammy` pinned by its `@sha256:` digest in the `FROM` line of `bol-app/Dockerfile`, so a rebuild uses the same base until the digest is moved; the tag itself moves to each Java 17 patch and Ubuntu 22.04 update. **Update rule:** move the digest, then rebuild and redeploy the image, after each quarterly Java critical patch update (January, April, July, October) and whenever an advisory concerns the JRE or Ubuntu 22.04; move to the next Ubuntu LTS tag (`17-jre-noble`) before Ubuntu 22.04's standard support ends in April 2027. **Moving a digest (sha256):** look up the multi-platform index digest with `docker buildx imagetools inspect <image>:<tag>` (its `Digest:` line, not a per-platform manifest digest, so the `linux/amd64` build and a native build on another platform use the same pin), replace the `@sha256:` part of the line, rebuild the image, run its checks (`docker inspect` of the health check, user and entrypoint) and commit the line. The same routine and the same moments apply to the `image:` lines of `bol-app/docker-compose.yml`. The image's `HEALTHCHECK` probes `/actuator/health/liveness` with the `curl` of the base image on the port of `BOL_SERVER_PORT` (default 8082), so `docker ps` shows the container `unhealthy` when the liveness group is down. The image sets `JDK_JAVA_OPTIONS=-XX:MaxRAMPercentage=70.0`: the heap takes 70% of the container memory limit, the rest is left for JCo native memory, metaspace and thread stacks. A deployment sets `JDK_JAVA_OPTIONS` on the container to change it.

The root `./mvnw test` of "Tests and coverage" installs nothing and builds no image, so step 2 stays the way to install the modules and step 3 the way to ship `bol-app`. The root build does not depend on an installed `bol-adapter` test-jar: it compiles the helper classes in the same run, before `bol-app`.

## Tests and coverage

Once step 1 of the build sequence has run, one command at the root runs the tests of all four modules (`bol-coverage` holds no product tests; it aggregates their coverage):

```
./mvnw test
```

The tests of `bol-app` include the SAP-side Replay (see "SAP-side Replay"), which needs SAP's native JCo library for your platform in `bol-app/odp/` or in the directory named by `-Dsapjco.native.dir=<dir>` (see "SAP JCo"); without it the build fails. Every test JVM runs with the JaCoCo agent. This command is the gate over every test; with `-Pbroker-smoke` it is the full run before a release (see "Pre-merge gate"). It fails on:

- a static-analysis hit in hand-written code of any of the four modules: javac `-Xlint:all,-processing,-try` fails the compile on a warning, then PMD, Checkstyle and SpotBugs run in that order at `process-test-classes`, before the tests of the module (see "Static analysis reports" for tools, scope, rule files and exclusions);
- the coverage and checklist checks below: the coverage module, `bol-coverage`, runs in the same test phase after the tests of the other modules, builds one aggregate report from the execution data of `bol-common`, `bol-adapter` and `bol-app` and prints the lines listed next.

What `bol-coverage` prints:

- one `[coverage]` line per module with the line and the branch coverage of its code, ending in `ok` or `UNDER 80%`. A module's figure counts the tests of every module, so `bol-adapter` code exercised by a test in `bol-app` counts for `bol-adapter`. Line coverage under 80% fails the build naming the module and its figure; branch coverage is printed, not enforced;
- one `[checklist] ids:` line with the checklist ids found in the test reports, and one `[checklist] missing:` line with every id of `bol-coverage/checklist.txt` that no test carries (`none` when complete). A missing id fails the build naming the id. L7-02 belongs to the broker smoke test of `bol-app`, `SampleTableTopicBrokerTest`, which the default build does not run and a run with `-Pbroker-smoke` runs (see "Broker smoke test" and "Pre-merge gate"); its line in the list, `L7-02 opt-in bol-app/src/smoke-test`, makes the check find the id in the smoke test's source instead of the test reports. Only tests that ran in this build count: a skipped test case (`@Disabled`, a failed assumption) carries no id, and a report older than the start of the Maven run (a test class removed since, a module left out with `-pl`) is not read; each such report is named on a `[checklist] stale report not read:` line.

Each failure is printed as a `[gate] FAIL` line, and the build ends in BUILD FAILURE with the message `coverage gate failed: ` followed by all of them; a passing gate prints `[gate] ok`. A run without execution data (no aggregate report) or with a module without counted lines also fails. The same `[coverage]` and `[checklist]` lines are written to `bol-coverage/target/coverage-summary.txt` and `bol-coverage/target/checklist-ids.txt`. The full report lies at `bol-coverage/target/site/jacoco-aggregate/` (HTML, XML and CSV).

With `-DskipTests` (or `-Dmaven.test.skip=true`) the coverage and checklist checks are skipped, so `./mvnw install -DskipTests` stays green on coverage. The static analysis is not test-scoped: javac lint, PMD, Checkstyle and SpotBugs also run, and fail, in `./mvnw install -DskipTests` and `./mvnw package -DskipTests`. `-Dmaven.test.skip=true` compiles no test classes, so the PMD and SpotBugs gates, which analyse test code, are skipped with it (root profile `skip-gates-with-maven-test-skip`); javac lint and Checkstyle still run. `-Dmaven.test.skip=true` also does not install the `bol-adapter` test-jar, and `bol-app` leaves its test-jar dependency out then (profile `adapter-test-helpers`), so a later `-pl bol-app` command that compiles tests needs step 2 of the build sequence again.

A root run limited to named test classes (`./mvnw test -Dtest=<Class,…>` without `-pl`) still runs `bol-coverage` after the modules it aggregates, and its aggregate gate cannot pass on a few classes; such a run carries `-pl '!bol-coverage'` and `-Dsurefire.failIfNoSpecifiedTests=false`. The coverage and checklist lines come from the full root run only.

No class is excluded from the figures: the classes the build generates, the sample table's Avro class (`bol-adapter`, from `src/main/avro`) and the MapStruct implementations, lie in the packages of the hand-written code and are counted with it.

Each test's display name starts with the checklist id of the behaviour it asserts, for example `@DisplayName("L1-05 ids are unique and strictly increasing within one generator")`. A test without an id does not show up in the `[checklist]` line. A new checklist behaviour adds its id to `bol-coverage/checklist.txt`, one id per line; from then on the gate fails until a test carries it.

`bol-coverage` holds only the gate: the aggregate report, the figures, the id check and `checklist.txt`; it is not installed or deployed.

### Pre-merge gate

A change passes these commands at the root before it is merged:

```
./mvnw install -DskipTests
./mvnw test -pl <module> -Dtest=<Class,…> -Dsurefire.failIfNoSpecifiedTests=false
./mvnw test -Pbroker-smoke -Dbroker-smoke.tests=SampleTableTopicBrokerTest -pl bol-app
```

- `install -DskipTests` builds and installs every module and runs the static analysis (javac lint, PMD, Checkstyle, SpotBugs; see "Static analysis reports"); the coverage and checklist checks are skipped with it.
- The targeted run tests the classes the change touches: `-pl` names their module, or several separated by commas, and `-Dtest` the classes; `-Dsurefire.failIfNoSpecifiedTests=false` keeps a listed module without a matching class from failing the run. Run it after the install line, so that `bol-app` takes the `bol-adapter` test-jar of the same checkout.
- The broker command runs only when the change touches the producer or the table-topic path: it runs the broker smoke test L7-02, `SampleTableTopicBrokerTest`, alone (profile `broker-smoke-alone` skips the other tests of `bol-app`; see "Broker smoke test").

Prerequisites: step 1 of the build sequence; for a targeted run of `bol-app`, SAP's native JCo library as in "Tests and coverage"; for the broker command, Docker. Without Docker, `SampleTableTopicBrokerTest` is skipped (`Docker is needed for L7-02: not run`), and a skipped L7-02 is no pass.

The full run, every test, L7-02 and the coverage gate, is the run before a release, not part of every change:

```
./mvnw test -Pbroker-smoke
```

## Static analysis reports

### Static analysis in the gate

The four tools below run over hand-written code in `./mvnw install -DskipTests` and in every test run (see "Tests and coverage" and "Pre-merge gate"), and any hit fails the build:

| Tool | When | Rule file |
|---|---|---|
| javac lint `-Xlint:all,-processing,-try` with `failOnWarning` | `compile` and `test-compile` | root `pom.xml`, `maven-compiler-plugin` |
| PMD 7 (`maven-pmd-plugin` 3.28.0), execution `pmd-gate` | `process-test-classes`, first | `config/pmd/ruleset.xml` |
| Checkstyle 9.3 (`maven-checkstyle-plugin` 3.3.0), execution `checkstyle-gate` | `process-test-classes`, after PMD | `config/checkstyle/javadoc.xml` |
| SpotBugs (`spotbugs-maven-plugin` 4.8.3.1), execution `spotbugs-gate`, effort `Max`, threshold `Low`, tests included | `process-test-classes`, after Checkstyle | `config/spotbugs/exclude.xml` |

The rule sets:

- `config/checkstyle/javadoc.xml`: the Javadoc standard (below) plus `UnusedImports`, `RedundantImport`, `AvoidStarImport`, `IllegalType` and `IllegalInstantiation` for `StringBuffer`, `NeedBraces`, `HideUtilityClassConstructor` and `ParameterNumber`. `MissingJavadocMethod` does not apply to the test trees (`src/test`, `src/smoke-test`), which carry class-level Javadoc only.
  - `ParameterNumber`: at most five parameters per method and constructor (`max` 5, `ignoreOverriddenMethods`, so an overriding method keeps the signature of its contract), in main sources; the test trees `src/test` and `src/smoke-test` are not limited. Parameters that belong together travel as a record next to the class that takes them (for example `OdpServicePipeline`, `OdpServiceTable`).
- `config/pmd/ruleset.xml`: the rules of the gate, each with a comment naming what it finds: `UnnecessaryImport`, `ControlStatementBraces`, `UseUtilityClass`, `UnusedPrivateField`, `UnusedPrivateMethod`, `UnusedLocalVariable`, `MissingSerialVersionUID`, `UseLocaleWithCaseConversions`, `AppendCharacterWithChar`, `ReturnEmptyCollectionRatherThanNull`, `UnnecessaryModifier`. A further rule joins only when the code holds no hit of it.
- `config/spotbugs/exclude.xml`: the generated classes, the noise patterns and the residual sites (see below).

Scope: `src/main/java` and `src/test/java` of `bol-common`, `bol-adapter`, `bol-app` and `bol-coverage`, plus `src/smoke-test/java` of `bol-app`. The source directories are set explicitly in the poms, never taken from the compile source roots, because those of `bol-adapter` hold its generated sources. `src/smoke-test` is compiled only under the profile `broker-smoke`: Checkstyle and PMD read its sources in every gate run (PMD's type resolution sees its compiled classes only under `broker-smoke`), javac lint and SpotBugs reach it only under `broker-smoke`, that is in the broker command of the pre-merge gate and in the full run.

javac in `bol-adapter`: javac cannot filter warnings by path, and the main compile of `bol-adapter` also compiles the sample table's Avro class (`target/generated-sources/avro`) and the MapStruct implementations. So its `default-compile` runs with lint off (`-Xlint:none`, no fail on warning), and a second execution `lint-main` at `process-classes` recompiles `src/main/java` alone with the root lint settings, resolving the generated types from `target/classes`. `lint-main` writes its annotation-processor output to `target/lint-annotations` and its classes into `target/classes` again, with the same bytes. The antrun execution `reset-lint-main-status` (at `process-sources`) deletes the incremental-build status of `lint-main`, so it recompiles on every build, not only after `clean`. All other modules, and every `testCompile`, use the root lint settings.

A hit is fixed in the code. Where the flagged code is behaviour by design, the site is silenced locally with a comment giving the reason:

- javac: `@SuppressWarnings("<lint category>")`;
- PMD: `@SuppressWarnings("PMD.<Rule>")`;
- Checkstyle: `@SuppressWarnings("checkstyle:<Rule>")` (read by `SuppressWarningsHolder` and `SuppressWarningsFilter`), for example `@SuppressWarnings({"PMD.UseUtilityClass", "checkstyle:HideUtilityClassConstructor"})` on the Spring Boot application class, which Spring must be able to instantiate;
- SpotBugs: one `<Match>` on the class and the pattern, with a reason comment, in the "Residual sites" section of `config/spotbugs/exclude.xml`.

A rule is turned off in a rule file only for a category of the noise list below, with its reason in the file and here.

### Exclusions and their reasons

- **Generated code under `target/`** (the sample table's Avro class and the MapStruct implementations of `bol-adapter`): its source is a schema or an annotation processor, not hand-written code, and every build overwrites it. Checkstyle filters `target/` out in its rule file, PMD excludes `target/`, SpotBugs excludes the sample table's Avro class by its class name and every `*MapperImpl`.
- **Noise rules**, which flag code that is right for this code base:
  - javac `processing` (warnings about annotation processing, not about the sources) and `try` (`try (var ignored = …)` holds a resource only for its scope and never names it);
  - PMD: the rule set holds only the swept rules, so the noise rules (`UnitTest*`, `LawOfDemeter`, `GuardLogStatement`, `AvoidDuplicateLiterals`, `SignatureDeclareThrowsException`, the thread and synchronisation rules, `UseConcurrentHashMap`, `LooseCoupling`, `ExcessiveImports`, `TooManyMethods`, the complexity metrics, `CloseResource`, the naming conventions) are not in it; the default-charset rules stay out too, so `new String(bytes)` without a charset is reported by SpotBugs (`DM_DEFAULT_ENCODING`);
  - Checkstyle: the rule set holds only the rules above, so `LineLength`, `FinalParameters`, `DesignForExtension`, `HiddenField`, `VisibilityModifier`, `MagicNumber`, `NewlineAtEndOfFile`, `RegexpSingleline` and the whitespace checks are not in it;
  - SpotBugs, each pattern with its reason in `exclude.xml`: `EI_EXPOSE_REP`, `EI_EXPOSE_REP2`, `MS_EXPOSE_REP` (Spring beans and Lombok DTOs hold injected collaborators and collections by design), `CT_CONSTRUCTOR_THROW` (constructors validate on purpose), the `UWF_*` patterns (fields written by Spring injection or Lombok), the `SING_*` patterns (singletons whose non-private constructor serves the tests), `RV_RETURN_VALUE_IGNORED_BAD_PRACTICE` (`offer` on an unbounded concurrent queue cannot fail), `VA_FORMAT_STRING_USES_NEWLINE` (SQL text blocks carry `\n` on purpose), `PZLA` (a null array return that callers test for), `REC_CATCH_EXCEPTION` (a boundary that logs and continues); in test code only (`*Test` classes and the test-only package `app.replay` of `bol-app`) `NP_NULL_ON_SOME_PATH*` (an NPE fails the test, which is the report wanted) and `SIC_INNER_SHOULD_BE_STATIC_ANON`.

### Warnings in the gate log

The log of `./mvnw install -DskipTests` carries no `[WARNING]` line. A test run adds one by design only: a run of `SampleTableTopicBrokerTest` (profile `broker-smoke`) without Docker skips the test (`Docker is needed for L7-02: not run`), and Surefire prints its skip summary as a `[WARNING] Tests run: …, Skipped: 1` line. No other test is skipped by design.

Any other `[WARNING]` line is a defect to remove at its source.

### Javadoc standard

The Javadoc standard is written once, as the Checkstyle configuration `config/checkstyle/javadoc.xml` (rules `MissingJavadocType` and `MissingJavadocMethod` at protected scope): every public and protected type, method and constructor of hand-written main code carries Javadoc that states its contract, that is what the caller gets, what `null` or an empty value means, which exception signals which failure and any side effect (a Kafka send, a lock, an SAP call); a sentence that only restates the name does not count. Exempt are methods carrying `@Override` and anything under `target/`; getters and setters are not exempt (`allowMissingPropertyJavadoc=false`: Checkstyle takes any `get…()` with one return for a getter, also one that calls SAP); public fields and enum constants need no Javadoc. The gate enforces it in every module.

## Broker smoke test

The broker smoke test of `bol-app`, `SampleTableTopicBrokerTest`, runs only under the Maven profile `broker-smoke` of `bol-app`, which is off by default: the default build neither compiles it nor has Testcontainers on its classpath, and starts no container. It needs Docker and steps 1 and 2 of the build sequence. `-Pbroker-smoke` added to any test run adds the smoke tests of `bol-app` to it, in a Surefire execution of their own after the other tests of `bol-app`; the full run (see "Pre-merge gate") uses it so, and `./mvnw test -Pbroker-smoke -pl bol-app` therefore runs the tests of `bol-app` too. To run the smoke test alone, from the root:

```
./mvnw test -Pbroker-smoke -Dbroker-smoke.tests=SampleTableTopicBrokerTest -pl bol-app
```

`-Dbroker-smoke.tests` runs only the named classes: it turns on the profile `broker-smoke-alone`, which skips the other tests of `bol-app`.

`SampleTableTopicBrokerTest` (checklist id L7-02) is the default of the profile of `bol-app`. It starts a Kafka broker and a Schema Registry in containers, creates the compacted table topic `CPT_CSALESORGANIZATIONDEX`, and sends the rows of the sample recording (`bol-app/src/test/resources/replay/sample/`) through the sample producer `SalesOrganizationDexProducer` and a real `KafkaTemplate`, with a load id. It reads the table topic back and expects one record per row: the row's key, an Avro value carrying the row's fields (for the deleted row its full last image, not a tombstone), the header `FLAGS` with the text `DELETED` on the deleted row and on no other, the header `load_id` with the load id as decimal text on every record, and the subject `CPT_CSALESORGANIZATIONDEX-value` in the registry. It fails if it has not ended after four minutes, and without Docker is reported as skipped with `Docker is needed for L7-02: not run`.

The profile kills the test JVM after twenty minutes (`forkedProcessTimeoutInSeconds` in the `broker-smoke` profile of `bol-app/pom.xml`). Testcontainers looks for Docker in its usual way: a client strategy set in `~/.testcontainers.properties` is tried before `DOCKER_HOST`.

## Measurements

Two classes in `bol-app` measure the cost of the path that carries every row. Their names end in `Measurement`, which matches no Surefire include, so the root build compiles them but never runs them. They run on demand through the `broker-smoke` profile, which runs only the class named in `-Dbroker-smoke.tests`. Both need steps 1 and 2 of the build sequence, and both run with `-Djacoco.skip=true` so that the JaCoCo agent does not weigh on the figures.

- `PerRowCostMeasurement` (`src/test`) times the per-row path alone: for each row, the decode of the JCo cells, the conversion to the DTO, and the hand-over to the batch sender, which builds the Avro record and the key and sends through a template that completes at once and keeps nothing. It uses the table of the sample recording (`SampleRecording` in the test sources of `bol-app`). The fetch pages are built and filled once, before the timing starts, and the rows are repeated until a run holds at least 200,000. It needs SAP's native JCo library (see "SAP JCo"), not Docker:

  ```
  ./mvnw test -pl bol-app -Pbroker-smoke -Dbroker-smoke.tests=PerRowCostMeasurement -Djacoco.skip=true
  ```

- `ProducerBatchingMeasurement` (`src/smoke-test`) sends the Avro records of the same table through a real `KafkaTemplate` to one Kafka broker in a container (`confluentinc/cp-kafka:7.6.1`), with the real Avro serializer over an in-memory schema registry. Rows go in chunks of 500, and each chunk waits for its acknowledgements, as the application does. It repeats the rows until a run holds at least 100,000 and measures four producer settings: `default` (the `spring.kafka.producer.*` keys of `common.properties`, which set neither `linger.ms` nor `batch.size`), then `linger.ms=20,batch.size=65536`, `linger.ms=100,batch.size=65536` and `linger.ms=100,batch.size=262144`. It needs Docker and fails without it with `Docker is needed for the broker-smoke profile: start Docker and rerun`:

  ```
  ./mvnw test -pl bol-app -Pbroker-smoke -Dbroker-smoke.tests=ProducerBatchingMeasurement -Djacoco.skip=true
  ```

The per-row and send measurements each do 3 warm-up runs and then 5 measured runs, and report the median of the 5. Rows per second is the row count divided by the wall time. Bytes per row (per-row measurement only) is the memory the calling thread allocated during the run divided by the row count. The per-row measurement prints one `[measure] per-row` line to the console and to `bol-app/target/measure/per-row.txt`; the send measurement prints one `[measure] send` line per producer setting to the console and to `bol-app/target/measure/send.txt`.

A tuning change on this path is kept only if, measured with the same command on the same machine before and after it, the median rows per second rises by at least 10 % or the median bytes per row falls by at least 10 %. Otherwise it is dropped and its figures are recorded with the change that tried it.

## REST API responses

The REST API answers JSON, except for the XSD and zip routes named below. Every handler that returns a JSON body declares `produces = application/json`, so a request that accepts only `application/xml` gets no XML body (`JsonOnlyTest`). An XML converter is still on the classpath (`bol-common` registers JAXB's `Jaxb2RootElementHttpMessageConverter` in `RestConfiguration`), which is why those handlers name their media type. The XSD routes (`GET /api/odp/tables/<TABLE>/xsd`, `GET /api/odp/views/<VIEW>/xsd`) answer the XSD file as `application/octet-stream`, and `GET /api/odp/views/xsd` answers a zip of them as `application/zip`; none of the three answers JSON.

This is a contract change for clients: `LocalDate`, `LocalTime` and `Instant` fields are now ISO-8601 strings, where they used to be numeric timestamps (arrays of numbers for `LocalDate` and `LocalTime`). The `madat` field of a KNB5 record, for example:

- before: `"MADAT":[2022,11,14]`
- after: `"MADAT":"2022-11-14"`

The format follows Spring Boot's `spring.jackson.*` properties, because the REST mapper is built from Boot's auto-configured `Jackson2ObjectMapperBuilder`; `spring.jackson.serialization.write-dates-as-timestamps=true`, for instance, brings the array form back. The mappers that write to Kafka and read or write CSV are separate and do not follow these properties.

A table name in a REST path or in `S4_TASK_LIST_WEEKDAY` / `S4_TASK_LIST_EVERYDAY` is matched against the SAP table name of the table catalog (`NSDM_V_MARDH`, not the short name `MARDH`) after trimming blanks, ignoring case and dropping one trailing `$`, so `t001`, ` T001 ` and `T001$` all name `T001`. An unknown name keeps each caller's answer: REST 400 "Invalid view name: …" (maintenance reset: "Invalid table name: …") and "unknown table …" for a slot task list.

Every error answers an RFC 9457 problem body with content type `application/problem+json` and the fields `type`, `title`, `status`, `detail` and `instance` (the request path). Two more properties sit beside them: `message`, which carries the same text as `detail` and is the text the old `{"message": …}` error body carried, so existing clients keep reading it; and `parameter`, the name of the parameter or part, on an error about one parameter or part. The statuses are:

- 400: a missing, mistyped or out-of-range parameter or part (a mistyped or invalid parameter is named in `detail`, its value is not quoted), an empty upload part `file`, an unreadable request body or multipart request, and an unknown table name;
- 404: an unmapped path;
- 405: a method the path does not support, with an `Allow` header;
- 406: an `Accept` header the route cannot serve, `application/xml` for example;
- 409: a reset while a load of the same table holds the table lock; retry once the load has finished;
- 413: an upload over the multipart size limit;
- 500: any other failure, with the fixed text `Unexpected error`; the cause goes to the log only;
- 502 and 503: a failure of SAP, with its message.

## Framework versions and advisories

Every library version the root `pom.xml` sets, plus the four frameworks it inherits from the Spring Boot parent, against the newest public patch release of the same minor line (Maven Central, or Confluent's repository for `io.confluent`; pre-releases and commercial-only releases do not count). Inherited versions are those of `spring-boot-dependencies`. Advisories come from the project's security page where it has one and from the GitHub advisory database for the Maven package otherwise; "none known" means that database lists no advisory for the audited version. Checked on 2026-11-23; the rows whose advisory cell ends in "looked up 2026-11-27" were checked on 2026-11-27. "Audited" is the version the advisories and the newest patch were checked against; "Chosen" is the version the build uses: the root `pom.xml` property, or the Spring Boot parent's managed version where the cell says "via parent". Plugin versions and the other libraries Boot manages are not listed.

| Framework (property) | Audited | Newest patch of the line | Advisories that apply to the audited version | Chosen |
|---|---|---|---|---|
| Spring Boot parent (`spring-boot-starter-parent`, `spring-boot.version`) | 3.2.5 | [3.2.12](https://repo1.maven.org/maven2/org/springframework/boot/spring-boot-starter-parent/maven-metadata.xml) | [CVE-2025-22235](https://spring.io/security/cve-2025-22235) (actuator `EndpointRequest` matcher) applies to 3.2.5 and 3.2.12, public fix only in 3.3.11 and 3.4.5; BOL calls no `EndpointRequest` | 3.2.12 |
| Spring Framework (`spring-framework.version`, inherited) | 6.1.6 (Boot 3.2.5) | [6.1.21](https://repo1.maven.org/maven2/org/springframework/spring-core/maven-metadata.xml) | 21 advisories on `spring-core`, `spring-web`, `spring-webmvc` and `spring-context` ([Spring advisories](https://spring.io/security)); 6.1.21 still has 15 of them (among them CVE-2025-41249, CVE-2026-41842, CVE-2026-41845 and CVE-2026-47884), whose 6.1 fixes are commercial only | 6.1.21 (override) |
| Spring Security (`spring-security.version`, inherited) | 6.2.4 (Boot 3.2.5) | [6.2.8](https://repo1.maven.org/maven2/org/springframework/security/spring-security-core/maven-metadata.xml) | [CVE-2025-22228](https://spring.io/security/cve-2025-22228) confirmed: affects 6.2.0 to 6.2.9, `BCryptPasswordEncoder` encodes the Basic password, the 6.2 fix 6.2.10 is commercial only; CVE-2024-38827 and CVE-2024-38821 fixed by 6.2.8; CVE-2026-22732 and CVE-2026-47838 (`spring-security-web`) fixed only on 6.5 and 7.0 | 6.2.8 (via parent) |
| Tomcat (`tomcat.version`, inherited) | 10.1.20 (Boot 3.2.5) | [10.1.62](https://repo1.maven.org/maven2/org/apache/tomcat/embed/tomcat-embed-core/maven-metadata.xml) | Fixes after 10.1.20 confirmed: [the Tomcat 10 security page](https://tomcat.apache.org/security-10.html) lists fixes in 24 releases from 10.1.25 to 10.1.62, and the GitHub advisory database lists 38 advisories for 10.1.20 (8 critical, 18 high) and none whose package range covers 10.1.62; CVE-2026-133325 (cluster TLS-PSK, [GHSA-j322-r8cv-7j54](https://github.com/advisories/GHSA-j322-r8cv-7j54), unreviewed, no package range, looked up 2026-11-26) affects 10.1.62, not 10.1.20, and waits for the unreleased 10.1.63, and BOL configures no Tomcat cluster | 10.1.62 (override) |
| Kafka clients (`kafka.version`, inherited) | 3.6.2 (Boot 3.2.5) | [3.6.2](https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/maven-metadata.xml) | [CVE-2024-31141](https://kafka.apache.org/community/cve-list/) confirmed: affects 2.3.0 to 3.7.0, fixed in 3.7.1 and 3.8.0, no 3.6 fix; BOL sets no ConfigProvider. Also CVE-2025-27817 (fixed 3.9.1), CVE-2026-33558 and CVE-2026-35554 (fixed 3.9.2) | 3.6.2 (via parent) |
| springdoc (`springdoc-openapi-starter-webmvc-ui.version`) | 2.2.0 | [2.2.0](https://repo1.maven.org/maven2/org/springdoc/springdoc-openapi-starter-webmvc-ui/maven-metadata.xml) | none known ([GitHub advisories](https://github.com/advisories?query=ecosystem%3Amaven+springdoc-openapi-starter-webmvc-ui)) | 2.2.0 |
| swagger-core models and annotations (`swagger-core-jakarta.version`) | 2.2.15 | [2.2.56](https://repo1.maven.org/maven2/io/swagger/core/v3/swagger-models-jakarta/maven-metadata.xml) | none known for `swagger-models-jakarta` and `swagger-annotations-jakarta` ([GitHub advisories](https://github.com/advisories?query=ecosystem%3Amaven+io.swagger.core.v3)), looked up 2026-11-27 | 2.2.15 |
| Confluent (`confluent.version`) | 7.6.1 | [7.6.15](https://packages.confluent.io/maven/io/confluent/kafka-avro-serializer/maven-metadata.xml) | none known for `kafka-avro-serializer` and `kafka-schema-registry-client` ([GitHub advisories](https://github.com/advisories?query=ecosystem%3Amaven+io.confluent)) | 7.6.15 |
| Avro (`avro.version`) | 1.11.4 | [1.11.5](https://repo1.maven.org/maven2/org/apache/avro/avro/maven-metadata.xml) | none known ([GitHub advisories](https://github.com/advisories?query=ecosystem%3Amaven+org.apache.avro)) | 1.11.5 |
| MapStruct (`mapstruct.version`) | 1.5.5.Final | [1.5.5.Final](https://repo1.maven.org/maven2/org/mapstruct/mapstruct/maven-metadata.xml) | none known ([GitHub advisories](https://github.com/advisories?query=ecosystem%3Amaven+mapstruct)) | 1.5.5.Final |
| Lombok (`lombok.version`) | 1.18.34 | [1.18.48](https://repo1.maven.org/maven2/org/projectlombok/lombok/maven-metadata.xml) | none known ([GitHub advisories](https://github.com/advisories?query=ecosystem%3Amaven+lombok)) | 1.18.48 |
| lombok-mapstruct-binding (`lombok-mapstruct-binding.version`) | 0.2.0 | [0.2.0](https://repo1.maven.org/maven2/org/projectlombok/lombok-mapstruct-binding/maven-metadata.xml) | none known ([GitHub advisories](https://github.com/advisories?query=ecosystem%3Amaven+lombok-mapstruct-binding)) | 0.2.0 |
| commons-io (`commons-io.version`) | 2.16.1 | [2.16.1](https://repo1.maven.org/maven2/commons-io/commons-io/maven-metadata.xml) | none known ([GitHub advisories](https://github.com/advisories?query=ecosystem%3Amaven+commons-io)), looked up 2026-11-27 | 2.16.1 (raised from 2.14.0 to the upper bound commons-compress 1.26.2 asks for) |
| commons-compress (`commons-compress.version`) | 1.26.2 | [1.26.2](https://repo1.maven.org/maven2/org/apache/commons/commons-compress/maven-metadata.xml) | none known ([GitHub advisories](https://github.com/advisories?query=ecosystem%3Amaven+commons-compress)), looked up 2026-11-27 | 1.26.2 (raised from 1.26.1 to the upper bound avro 1.11.5 asks for) |
| commons-lang3 (`commons-lang3.version`) | 3.14.0 | [3.14.0](https://repo1.maven.org/maven2/org/apache/commons/commons-lang3/maven-metadata.xml) | [CVE-2025-48924](https://github.com/advisories/GHSA-j288-q9x7-2f5v) (medium, uncontrolled recursion in `ClassUtils.getClass` on long input) applies to 3.14.0, fixed only in 3.18.0; BOL calls no commons-lang3 `ClassUtils` ([GitHub advisories](https://github.com/advisories?query=ecosystem%3Amaven+commons-lang3)), looked up 2026-11-27 | 3.14.0 (override, raised from 3.13.0 to the upper bound commons-compress 1.26.2 asks for) |
| commons-codec (`commons-codec.version`) | 1.17.0 | [1.17.2](https://repo1.maven.org/maven2/commons-codec/commons-codec/maven-metadata.xml) | none known ([GitHub advisories](https://github.com/advisories?query=ecosystem%3Amaven+commons-codec)), looked up 2026-11-27 | 1.17.0 (override, raised from 1.16.1 to the upper bound commons-compress 1.26.2 asks for) |
| SAP JCo (`com.sap.conn.jco.sapjco3.version`) | 3.1.7 | not public: the [SAP JCo download](https://support.sap.com/jco) needs an SAP login | not checked: SAP publishes JCo notes behind the same login | 3.1.7 (the version the `SAP JCo` section requires) |
| commons-collections4 (`commons-collections4.version`) | 4.4 | [4.4](https://repo1.maven.org/maven2/org/apache/commons/commons-collections4/maven-metadata.xml) | none known ([GitHub advisories](https://github.com/advisories?query=ecosystem%3Amaven+commons-collections4)) | 4.4 |
| bcpkix-fips (`bcpkix-fips.version`) | 1.0.8 | [1.0.13](https://repo1.maven.org/maven2/org/bouncycastle/bcpkix-fips/maven-metadata.xml) | none known ([GitHub advisories](https://github.com/advisories?query=ecosystem%3Amaven+bcpkix-fips)) | 1.0.13 |
| bc-fips (`bc-fips.version`) | 1.0.2.6 | [1.0.2.7](https://repo1.maven.org/maven2/org/bouncycastle/bc-fips/maven-metadata.xml) | CVE-2026-8763 (critical), CVE-2026-13505 and CVE-2026-13506 (high), all fixed in 1.0.2.7 ([GitHub advisories](https://github.com/advisories?query=ecosystem%3Amaven+bc-fips)) | 1.0.2.7 |
| blake3jni (`blake3jni.version`) | 0.2.2 | [0.2.2](https://repo1.maven.org/maven2/io/lktk/blake3jni/maven-metadata.xml) | none known ([GitHub advisories](https://github.com/advisories?query=ecosystem%3Amaven+blake3jni)) | 0.2.2 |
| JSR 305 annotations (`jsr305.version`) | 3.0.2 | [3.0.2](https://repo1.maven.org/maven2/com/google/code/findbugs/jsr305/maven-metadata.xml) | none known ([GitHub advisories](https://github.com/advisories?query=ecosystem%3Amaven+jsr305)), looked up 2026-11-27 | 3.0.2 |
| opentest4j (`opentest4j.version`) | 1.3.0 | [1.3.0](https://repo1.maven.org/maven2/org/opentest4j/opentest4j/maven-metadata.xml) | none known ([GitHub advisories](https://github.com/advisories?query=ecosystem%3Amaven+opentest4j)), looked up 2026-11-27 | 1.3.0 |
| Testcontainers (`testcontainers.version`) | 1.20.4 | [1.20.6](https://repo1.maven.org/maven2/org/testcontainers/testcontainers/maven-metadata.xml) | none known ([GitHub advisories](https://github.com/advisories?query=ecosystem%3Amaven+testcontainers)) | 1.20.6 |

**Remaining gap.** The Spring Boot 3.2 line left open-source support on 2024-12-31 and commercial support on 2025-12-31 ([Spring Boot support](https://spring.io/projects/spring-boot#support), [endoflife.date](https://endoflife.date/spring-boot)); no 3.x line has open-source support any more (3.5 ended on 2026-06-30), and the supported lines are 4.0, 4.1 and 4.2. A move to Spring Boot 4.1 (4.1.3 brings Spring Framework 7.0.11, Spring Security 7.1.3, Tomcat 11.0.27 and Kafka 4.2.2, per its [`spring-boot-dependencies`](https://repo1.maven.org/maven2/org/springframework/boot/spring-boot-dependencies/4.1.3/spring-boot-dependencies-4.1.3.pom)) with Confluent 8.2 (Kafka 4.2, newest patch 8.2.5, per [Confluent's interoperability table](https://docs.confluent.io/platform/current/installation/versions-interoperability.html)) would close CVE-2025-22228 (Spring Security 7 is outside its affected range), CVE-2024-31141 and the other Kafka client advisories above (all fixed by 4.1.2), CVE-2025-22235, and the Spring Framework advisories whose 6.1 fixes are commercial only. It is a major-version move and is not made here. No dependency audit runs in the build: the versions above are checked by hand.

## Upgrading and releasing

Concerns: root `pom.xml`, every module's `pom.xml`, `bol-app`

**Moving Confluent.** The platform images (broker and Schema Registry) run one Confluent Platform version; the client libraries `kafka-avro-serializer` and `kafka-schema-registry-client` take `confluent.version` from the root `pom.xml`. On a move to another Confluent line, these places move together, in one change:

1. `bol-app/docker-compose.yml`: the two `image:` lines of Kafka (`cp-kafka`) and Schema Registry (`cp-schema-registry`), each with its `@sha256:` digest.
2. `SmokeImages` in `bol-app/src/smoke-test/java/com/eadx/bol/odptokafka/app/smoke/`: the constants `KAFKA` and `SCHEMA_REGISTRY` hold the same two `image:` values, tag and `@sha256:` digest, character for character; `SampleTableTopicBrokerTest` and `ProducerBatchingMeasurement` take their images from them.
3. `confluent.version` in the root `pom.xml`. It is already on the newest patch of its line, so within the line the images can move to a newer patch without it; on a line change it moves with them. The Kafka client it runs against comes from the Spring Boot parent (`kafka.version`), so pick a Confluent line whose Kafka version matches it.
4. This README: the image versions named in "Measurements" and "Local stack", and the Confluent row of "Framework versions and advisories".

Move each digest as in "Moving a digest (sha256)" (build sequence step 3), then run the build without tests and the broker command of the pre-merge gate (`./mvnw install -DskipTests` and `./mvnw test -Pbroker-smoke -Dbroker-smoke.tests=SampleTableTopicBrokerTest -pl bol-app`, needs Docker; see "Pre-merge gate"). A `grep -rn` for the old version, without `target/`, shows what is left.

**Moving Spring Boot.** The parent version is the `<version>` of `spring-boot-starter-parent` in the root `pom.xml`. The root property `spring-boot.version` repeats it for the `spring-boot-configuration-processor` entry of the compiler's `annotationProcessorPaths` and moves with it. Six root properties override a version the parent manages, each marked `Boot override` with the parent's own version in its comment: `spring-framework.version`, `tomcat.version`, `lombok.version`, `commons-lang3.version`, `commons-codec.version` and `testcontainers.version` (`commons-lang3` and `commons-codec` are raised to the upper bound `commons-compress` asks for, which the enforcer's `requireUpperBoundDeps` checks). After a parent move, drop each override the new parent reaches or passes, re-check the others, and update "Framework versions and advisories" (audited versions, advisories, chosen column, check date). Spring Security (`spring-security.version`) and the Kafka clients (`kafka.version`) follow the parent; a move of the Kafka client line also moves Confluent (above). Then run the build without tests and the full run of the pre-merge gate (`./mvnw install -DskipTests` and `./mvnw test -Pbroker-smoke`, needs Docker; see "Pre-merge gate"), which runs every test, the broker smoke test L7-02 and the coverage gate.

**Excluded from the upper-bound check.** The enforcer's `requireUpperBoundDeps` rule in the root `pom.xml` excludes three artifacts that the Confluent client libraries ask for in a newer version than the build uses. `org.apache.kafka:kafka-clients`: the Confluent 7.6 artifacts ask for Confluent's own build line `7.6.x-ccs`; the Kafka client stays on the version Spring Boot manages (`kafka.version`, 3.6.2). `com.fasterxml.jackson.core:jackson-databind` and `com.fasterxml.jackson.dataformat:jackson-dataformat-csv`: the Confluent 7.6.15 serializers (`kafka-avro-serializer`, `kafka-schema-registry-client`) are built against Jackson 2.18.11, while Spring Boot 3.2 manages the 2.15 line (2.15.4); raising the two would move them off the line every other Jackson module stays on, so Jackson moves with the Boot parent. The risk is accepted: Confluent serializer code built against Jackson 2.18 runs on 2.15, and a call into a Jackson method added after 2.15 fails at run time with `NoSuchMethodError`, not at build time. Spring and Spring Boot are not moved for it. On a move of the Spring Boot parent, compare the new parent's Jackson and Kafka versions with those of the Confluent line in use and drop each exclusion the new parent no longer needs.

**Version and image tag.** The product version is the `<version>` of the root `pom.xml`; the modules inherit it, and the dependencies between modules use `${project.version}`. The version now is the first release, `1.0.1`; between releases the line works on the next version with `-SNAPSHOT`:

- A release sets the root `<version>`, the `<version>` in the `<parent>` block of the four module poms (Maven needs it literal there), `ARG JAR_FILE` in `bol-app/Dockerfile` and the jar name in build sequence step 3, in "Running the application locally", in "Third-party licences", in `THIRD-PARTY-NOTICES.md` and in `tools/licences/check-app-libraries.sh` to the release version `X.Y.Z`, all found with `git grep -n -w '1\.0\.1'` (this paragraph included). It builds in build-sequence order, so that `bol-app` resolves the newly installed `bol-adapter`, tags the release commit `v<version>`, and then moves the same places to the next `-SNAPSHOT`.
- The `bol-app` image of a release is tagged with that version (`<registry>/bol-app:<version>` for `<tag>` in build sequence step 3).
- A pushed image tag is never overwritten: any later image, a moved base digest included, gets a new version.
- The next version is chosen by the change: patch for fixes and moved base images, minor for new tables and other backward-compatible changes, major for a change of a topic's value schema.

## Licence

BOL is source-available, licensed under the Apache License, Version 2.0 with the "Commons Clause" License Condition v1.0: use, modification and redistribution follow Apache 2.0, and the clause withholds the right to sell BOL, meaning to offer for a fee a product or service (hosting, consulting and support included) whose value derives entirely or substantially from it. `LICENSE` holds the text, `NOTICE` the copyright line (Copyright 2026 EADX). Third-party code and binaries in this repository keep their own licences (next section).

## Third-party licences

The build downloads its dependencies from their repositories under their own licences. Among them are weak-copyleft ones: logback, the `jakarta.*` APIs and `aspectjweaver`. Whoever redistributes a built jar or image must ship their notices. One list names what the built jar redistributes, each library with version and licence. Every `bol-app` build generates `THIRD-PARTY-bol-app.txt` (`license-maven-plugin`, goal `add-third-party`) and ships it inside the jar as `BOOT-INF/classes/THIRD-PARTY-bol-app.txt`: one line per library in `BOOT-INF/lib` except the `bol-*` modules, including SAP JCo (`com.sap.conn.jco.sapjco3`), plus a line for the native library `libsapjco3.so` that the image adds. A library whose POM declares no licence fails the build until `bol-app/src/license/override-THIRD-PARTY.properties` gives it one, with a `# source:` comment. `tools/licences/check-app-libraries.sh bol-app/target/bol-app-1.0.1-exec.jar` (after step 2 of the build sequence) compares that list with the jar's `BOOT-INF/lib` and prints `PASS app libraries` or `FAIL …` (exit 1). `THIRD-PARTY-NOTICES.md` points to the list and names the two items that come from SAP: SAP JCo and its native library.

## SAP JCo

Concerns: `bol-adapter`, `bol-app`

This repo contains no part of SAP JCo. Use the SAP JCo 3.1.7 archives you hold from SAP.

The Java archive. `bol-adapter` and `bol-app` depend on `com.sap.conn.jco:com.sap.conn.jco.sapjco3:3.1.7`. On each build machine, install `sapjco3.jar` from the 3.1.7 archive once with the command of step 1 of the build sequence.

Alternatively, deploy it once to your artifact repository:

```
./mvnw deploy:deploy-file -Dfile=<path>/sapjco3.jar -DgroupId=com.sap.conn.jco -DartifactId=com.sap.conn.jco.sapjco3 -Dversion=3.1.7 -Dpackaging=jar -Durl=<repository URL> -DrepositoryId=<server id>
```

The dependency is an ordinary one: no `system` scope, no `lib/` directory in the repo.

The native library for the image. Before `docker build`, put the Linux x86_64 `libsapjco3.so` from SAP's `linuxx86_64` 3.1.7 archive at `bol-app/odp/libsapjco3.so`. That path is git-ignored (the root `.gitignore`), so the library is never committed. The `Dockerfile` copies it to `/usr/lib/libsapjco3.so`.

The native library for local runs. When you run the application outside the image, SAP's library for your platform goes on the library path: `-Djava.library.path=<dir>`, or `LD_LIBRARY_PATH` on Linux, `DYLD_LIBRARY_PATH` on macOS.

The native library for the tests. The tests of `bol-app` (`./mvnw test -pl bol-app`, or `./mvnw test`, at the root) need SAP's 3.1.7 library for the platform the build runs on: `libsapjco3.so` on Linux, `libsapjco3.dylib` on macOS, `sapjco3.dll` on Windows. By default the build looks in `bol-app/odp/`, the directory the image build uses; the Linux and macOS file names there are git-ignored (the root `.gitignore`). To use another directory, pass `-Dsapjco.native.dir=<dir>`. The Maven property `sapjco.native.dir` reaches the test JVM as `java.library.path`, next to the JaCoCo agent. On macOS this is the only way: `DYLD_LIBRARY_PATH` does not reach a test JVM started through `./mvnw`. A check runs before the first Replay test. If the library is missing, that check fails the build with one message:

```
SAP JCo native library <file> (JCo 3.1.7) not found in <dir>. Put SAP's library for this platform there, or point -Dsapjco.native.dir at the directory that holds it.
```

Classic repository lookups. Both destination providers, the application server one and the message server one under profile `ms`, set `jco.destination.repository_roundtrip_optimization=0` beside the `jco.client.*` properties. Why: with its default, JCo 3.1.7 looks up function and structure metadata through a function module an SAP account may not be allowed to call, so the first function call is refused. The original product ran JCo 3.0.11, which never made that call. The value `0` makes JCo use the classic lookups. It is fixed in code, not configurable.

The limit: this repo is built and documented for SAP JCo 3.1.7 only. A release that accepts only the file name `sapjco3.jar` (3.1.13 does) needs a change to how the archive is packaged, which is not part of this repo.

## Table-topic contract

Concerns: `bol-common`, `bol-adapter`

What a reader of a table topic can rely on. Each statement is pinned by a test.

- Topic: `CPT_<AvroRecord>[_<VERSION>]`, built by `TableTopicName` (`bol-common`): the prefix `CPT_`, the Avro record name as given and, when a version is set, `_` and the version upper-cased; a blank version adds nothing. The sample table's topic is `CPT_CSALESORGANIZATIONDEX`. Table topics are compacted (`cleanup.policy=compact`) and created by `kafka-topics/create_table_topics.sh` with `kafka-topics --create --if-not-exists`.
- Key: a string. In each key part every `\` becomes `\\`, then every `.` becomes `\.`; the parts are joined with `.`, and a null part is written empty.
- Value: Avro in the schema registry's wire format. The producer registers the schema itself (`auto.register.schemas=true`) under the registry's default subject `<topic>-value`.
- Headers: `FLAGS`, whose one value is `DELETED`; a reader drops an unknown flag with one WARN (`TableTopicHeaders`, `RecordFlag`, both in `bol-common`). Optional `load_id`: the load id as decimal text.
- A deleted record is the full last image of the record with `FLAGS=DELETED`, never a tombstone.
- Delivery: the producer runs with `acks=all`, set in `bol-common`'s `common.properties`, and with idempotence on, Kafka's default, which the product overrides nowhere. A key always goes to one partition, and the records of one key keep their order while the partition count stays as created: the product creates topics and alters none, so do not change it. Delivery is at-least-once: a failed send fails the load with its cause, a load run again sends its records again, and a reader can see a record more than once.
- Neither the product nor its topic script sets a compatibility level, so the schema registry's default compatibility applies.

## Adding a table

Concerns: `bol-adapter`

A table is a package of the classes below plus its Avro schema. `TableCatalog` reads each table's definition from its producer bean (`KafkaProducer#getDefinition()`).

| Piece | Extension point | On the sample |
|---|---|---|
| table definition | `TableDefinition` | `SampleTable` |
| DTO, one row as ODP delivers it | a class with JAXB and Jackson annotations, no base type | `SalesOrganizationDex` |
| Avro record | schema `bol-adapter/src/main/avro/C_SalesOrganizationDEX.avsc`, compiled by the Avro Maven plugin | `CSALESORGANIZATIONDEX` |
| mapper | `AvroDtoMapper` | `SalesOrganizationDexMapper` |
| key extractor | `Function<AVRO, String>` | `SalesOrganizationDexKeyExtractor` |
| producer | `BaseKafkaProducer` | `SalesOrganizationDexProducer` |
| service | `AbstractOdpService` with `OdpServiceTable` | `SalesOrganizationDexService` |
| switch | `bol.sample.enabled=true` (default off) | `SampleTableConfiguration` |

The sample lives in the package `com.eadx.bol.odptokafka.adapter.sample` of `bol-adapter` and is off unless `bol.sample.enabled=true`.

## Table classes and record values

Concerns: `bol-adapter`

The classes of the sample table (see "Adding a table") are written by hand; only its Avro record class is compiled from its schema by the Avro Maven plugin.

### SAP initial values and timestamp precision

ODP sends each row of `RODPS_REPL_ODP_FETCH_COLUMN` with only the cells that hold a non-initial value, and the adapter builds the record from the cells it receives, so a SAP initial value arrives in Kafka as `null`, not as the value itself: an amount or number of zero (`0`, `0.00`), the date `00000000`, the time `000000` (`00:00:00`), a blank text and a blank flag (see "SAP flags") all arrive as `null`. A real zero, a document posted at midnight and an empty text cannot be told from an absent value. The adapter does not default initial values per type. `InitialValueReplayTest` (test sources of `bol-app`) pins this on the sample recording's fetch page rewritten to the test-only typed table `TypedShapeTable`: a row whose decimal and date cells are absent gives a record with both fields `null`.

SAP decimal fields (XSD type `xs:decimal`, for example an amount of up to 23 digits with 2 decimals) are `Double` in the DTOs and travel as Avro `double`, exact to about 15 significant digits: larger amounts or finer scales can arrive rounded in Kafka, and sums over such fields can differ from the SAP totals in the last digits. The schemas keep `double` on purpose: an exact type (Avro `decimal`) is not a backward-compatible change of the existing registry subjects.

SAP timestamps (XSD type `xsd:dateTime`, `Instant` in the DTOs) travel as Avro `timestamp-millis`, epoch milliseconds. SAP sends up to seven fraction digits; every digit beyond the millisecond is truncated, not rounded: a timestamp cell of `20240115083000.1239870` arrives as `2024-01-15T08:30:00.123Z` (epoch milliseconds `1705307400123`), not `.124`. `TimestampPrecisionReplayTest` (test sources of `bol-app`) pins this on the sample recording's fetch page rewritten to the test-only typed table `TypedShapeTable`, whose timestamp cell carries seven fraction digits. The millisecond precision is kept on purpose: `timestamp-micros` would change the meaning of the long value in every timestamp field of the registered subjects.

### SAP flags

SAP flags (XSD type `xsd:boolean`, `Boolean` in the DTOs) are read by one rule on the ODP path and on the CSV path (`/api/odp/views/<TABLE>/importCsv`):

- `X`, in any case and with surrounding blanks ignored, is `true`; the literals `true` and `false` keep their value;
- a blank or empty value is `null`, the same as an absent (initial) value (a primitive `boolean` property reads it as `false`);
- any other value fails the record with the message `SAP flag <FIELD> holds '<value>'; only X, blank, true or false are accepted`. On the ODP path the load fails through its usual error path; a CSV import answers `400` with that message. No value becomes `false` silently.

A flag whose values on the wire are not `X` or blank is typed as text (`String` in the DTO, Avro `string`), so its loads keep running. Typing a field as text is a contract change: the value schema of the table's topic changes from boolean to text.

## Local stack

Concerns: `bol-app`

`bol-app/docker-compose.yml` starts the local stack on Confluent 7.6.1 (the version of the broker smoke test): Kafka, Schema Registry and AKHQ. The stack is for development on this machine only, never a deployment. Run the commands in `bol-app`; the first starts the stack and returns once it is healthy, the second stops it and deletes its data:

```
docker compose up -d --wait
docker compose down -v
```

It starts Kafka (KRaft mode), Schema Registry and AKHQ (port 9010). Every published port binds to `127.0.0.1`, so the stack (unauthenticated Kafka, Schema Registry and AKHQ) is reachable from this machine only. The host reaches Kafka at `localhost:9092` and Schema Registry at `http://localhost:8081`; containers on the compose network use `kafka:29092` and `http://schema-registry:8081`. Kafka and Schema Registry carry health checks, and Schema Registry and AKHQ start only once the services they depend on are healthy, so `--wait` returns once Kafka and Schema Registry both answer. The KRaft controller port (9093) stays inside the container. The broker creates no topic on its own (auto-creation is off, as on a real cluster): create the topics with `kafka-topics/create_table_topics.sh` (see "Running the application locally"; its defaults fit this stack). A producer that writes to a topic that does not exist fails with an unknown-topic error.

## Running the application locally

Concerns: `bol-app`

This starts `bol-app` from its jar on this machine, against the local stack, with the ODP services on and the sample table switched on, and runs one full load of the sample table `C_SALESORGANIZATIONDEX` (see "Adding a table"). Before the first run:

1. Build sequence steps 1 to 3 up to the package command, `./mvnw clean package -DskipTests -pl bol-app`; no image is needed. The jar is `bol-app/target/bol-app-1.0.1-exec.jar`.
2. The local stack is up: `docker compose up -d --wait` in `bol-app` (see "Local stack").
3. The sample table's topic `CPT_CSALESORGANIZATIONDEX` exists: from the root, `kafka-topics/create_table_topics.sh` creates it on the local stack (it runs `kafka-topics` in the container `kafka`; `KAFKA_TOPICS`, `BOOTSTRAP_SERVER`, `REPLICATION_FACTOR` and `PARTITIONS` override its defaults).
4. SAP's native library for your platform (`libsapjco3.so` on Linux, `libsapjco3.dylib` on macOS, `sapjco3.dll` on Windows) lies in one directory, for example `bol-app/odp/` where the tests look for it (see "SAP JCo").

The minimal variables, in the shell that starts the application (values are yours, never commit them):

```
export BOL_BASIC_AUTH_USERNAME=<operator user> BOL_BASIC_AUTH_PASSWORD=<operator password>
export BOL_BASIC_AUTH_READ_USERNAME=<read user> BOL_BASIC_AUTH_READ_PASSWORD=<read password>
export JCO_CLIENT_ASHOST=<SAP application server> JCO_CLIENT_USER=<SAP user> JCO_CLIENT_PASSWD=<SAP password>
export JCO_CLIENT_CLIENT=<SAP client> JCO_CLIENT_SYSNR=<SAP system number>
export ODP_SERVICES_ENABLED=true
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092 SCHEMA_REGISTRY_URL=http://localhost:8081
```

`JCO_CLIENT_CLIENT` and `JCO_CLIENT_SYSNR` have no default either; with `ODP_SERVICES_ENABLED=true` start-up fails naming the one that is empty. `KAFKA_BOOTSTRAP_SERVERS` and `SCHEMA_REGISTRY_URL` have no default, and start-up fails naming the one that is empty; the values above are the local stack's host addresses.

Then, from the root, one command; `--bol.sample.enabled=true` switches the sample table on:

```
java -Djava.library.path=<dir> -jar bol-app/target/bol-app-1.0.1-exec.jar --bol.sample.enabled=true
```

`<dir>` is the directory of step 4. The application listens on port 8082 (`BOL_SERVER_PORT`); `http://localhost:8082/actuator/health` answers without a login, and Swagger UI at `http://localhost:8082/swagger-ui.html` takes either credential. The ODP calls need a SAP system this machine can reach that serves the CDS view `C_SALESORGANIZATIONDEX`; the start itself is not checked by this repo's build.

One full load of the sample table, then its status:

```
curl -u "$BOL_BASIC_AUTH_USERNAME:$BOL_BASIC_AUTH_PASSWORD" -X POST -H 'X-Requested-With: XMLHttpRequest' http://localhost:8082/api/odp/tables/C_SALESORGANIZATIONDEX/full-loads
curl -u "$BOL_BASIC_AUTH_USERNAME:$BOL_BASIC_AUTH_PASSWORD" http://localhost:8082/api/odp/full-loads/<id>
```

The first call answers `202 Accepted` with the load's `id` and a `Location` header `/api/odp/full-loads/<id>`; the second answers the load's `state`: `QUEUED`, `RUNNING`, `DONE` with `records`, or `FAILED` with `cause`. Repeat it until the load is `DONE` or `FAILED`; the records are then on the topic `CPT_CSALESORGANIZATIONDEX`, which AKHQ on `http://localhost:9010` shows.

## ODP RFC restriction

Concerns: `bol-adapter`

State as of November 2026.

BOL reads S/4 data by calling the RFC function modules of SAP's ODP Data Replication API (`RODPS_REPL_ODP_OPEN`, `RODPS_REPL_ODP_FETCH_COLUMN`, `RODPS_REPL_ODP_CLOSE`, `RODPS_REPL_ODP_RESET`). SAP Note 3255746 states that customer and third-party applications are not permitted to use this API. Since SAP security note 3748819 (June 2026) a patched SAP system rejects such calls. SAP provides an opt-out (Note 3731818), reported to end with 2026. EADX has this from SAP's public CVE record (CVE-2026-44754) and from publications of other vendors, not from the note texts; read the notes with your SAP account before relying on it. The licence of this software grants no right towards SAP. Whether BOL may be run against your SAP system, and for how long it can, is for you to settle with SAP.

The route SAP names for third-party ODP consumption is the OData-based one; BOL does not implement it.

## SAP-side objects

Concerns: `bol-adapter`

The five function modules and the `ZVCI<TABLE>` ODP views live in your SAP system; this repo does not contain them. The Java code relies on this contract:

| Function module | Imports | Returns | Used by |
|---|---|---|---|
| `ZCREATE_CDS` | `IV_TABLE_NAME`; `IV_MASTER` = `X` for master data | `EV_DDL_NAME`; `EV_MESSAGE`, which must be `View Created Successfully`, `View Updated Successfully` or `No Change in Source Object` (any other text is an error) | the view-creation endpoints of `/api/odp` |
| `ZGET_CDS_VIEW` | `I_VIEW` | table `ET_OUT`: `NODENAME`, `DISPLAY_NAME`, `DESCRIPTION` | the view-lookup endpoints |
| `ZGET_CDS_XSD` | `IV_VIEW` | `RV_XML`, a binary XSD | the XSD endpoints |
| `ZGET_TABLE_NAMES` | `IV_TAB` | table `ET_OUT`: `TABNAME`, `DDTEXT` | the table-search endpoint |
| `ZGET_TABLE_RECORDS` | `IV_TABLE`; optional `IV_CONDITION`, built only from a validated field, operator and value (`FIELD OP 'value'`) | `RV_RECORDS` | the record-count endpoint and monitoring |

- The load opens context `ABAP_CDS` with the view name `ZVCI<TABLE>$E` and needs only the views, not the function modules.
- The authorisations of the RFC user and the package or function group are not documented here; read them from your own system.
- The objects live in and are maintained in your SAP system, and BOL's behaviour depends on this contract.

## Open question: a failed delta request

Concerns: `bol-adapter`

State as of November 2026.

A delta load opens one ODP request with extraction mode `D` (`RODPS_REPL_ODP_OPEN`), fetches its pages and sends them to Kafka. If the load fails after the request was opened (Kafka unavailable, a mapping error, a JCo error), BOL closes the request, and the next run of that table opens a new request with `D` again. BOL never reopens a failed request with extraction mode `R` (repeat).

What SAP's delta queue does with the failed request is not settled. If opening the next `D` request confirms the failed one, the records of the failed request are not delivered again and are missing from the table's topic; if it does not, they come with the next request. No documentation EADX could consult answers this, and it has not been tried against an SAP system.

A check on your development system settles it: change a record of a small table, let the delta load of that table fail after it opened its request (for example with the Kafka broker stopped), start the broker again and let the next delta load run. If the changed record arrives on the table's topic (see "Table-topic contract"), nothing is lost. If it does not, a failed delta loses its records, and BOL would have to repeat the failed request with `R` before its next `D`; until then, a full load of the table (`PUT /api/odp/views/<TABLE>/fullLoad`) delivers its current records again.

## Configuration, roles and environment variables

Concerns: `bol-app`

`bol-app/src/main/resources/application.properties` imports three files: `common.properties` from `bol-common`, `generated.properties` from `bol-adapter` and `runtime.properties` from `bol-app`. The profile file `application-ms.properties` (`bol-adapter`, profile `ms`) adds or overrides keys. A default can therefore live in another module than the one you are building.

No `.env` file is delivered. Every key below can be set through its Spring Boot name, the first entry under Variables (Spring Boot's rule: dots become underscores, dashes are dropped, upper case), or as a `-D` system property. A key whose file value is a `${VARIABLE:default}` placeholder can also be set by that variable, listed second; when both names are set the Spring Boot name wins, because the operating-system environment overrides config data. A key without placeholder has only its Spring Boot name. All 64 settings:

| Key | Variables | Default | File |
|---|---|---|---|
| `server.port` | `SERVER_PORT`, `BOL_SERVER_PORT` | `8082` | `runtime.properties` |
| `spring.application.name` | `SPRING_APPLICATION_NAME` | `bolRuntime` | `runtime.properties` |
| `delta.scheduler.delay.seconds` | `DELTA_SCHEDULER_DELAY_SECONDS`, `SCHEDULER_DELAY_SECS` | `30` | `runtime.properties` |
| `delta.scheduler.pool.size` | `DELTA_SCHEDULER_POOL_SIZE`, `SCHEDULER_POOL_SIZE` | `12` | `runtime.properties` |
| `application.scheduler.s4.full-load-view-list` | `APPLICATION_SCHEDULER_S4_FULLLOADVIEWLIST`, `S4_FULL_LOAD_VIEW_LIST` | empty: no table is loaded in full only | `runtime.properties` |
| `s4.scheduler.enabled` | `S4_SCHEDULER_ENABLED` | `false` | `runtime.properties` |
| `schedulers.enabled` | `SCHEDULERS_ENABLED` | `false` | `generated.properties` |
| `odp.services.enabled` | `ODP_SERVICES_ENABLED` | `false` | `runtime.properties` |
| `csv.file.batch.size` | `CSV_FILE_BATCH_SIZE` | `100` | `runtime.properties` |
| `sap.retry.backoff.initial-interval-ms` | `SAP_RETRY_BACKOFF_INITIALINTERVALMS` | `60000` | `runtime.properties` |
| `sap.retry.backoff.multiplier` | `SAP_RETRY_BACKOFF_MULTIPLIER` | `1.1` | `runtime.properties` |
| `sap.retry.backoff.max-interval-ms` | `SAP_RETRY_BACKOFF_MAXINTERVALMS` | `300000` | `runtime.properties` |
| `sap.retry.max-attempts` | `SAP_RETRY_MAXATTEMPTS`, `SAP_RETRY_MAX_ATTEMPTS` | `10`: about 14 minutes with the back-off above, then the start-up fails and readiness refuses traffic | `runtime.properties` |
| `management.endpoint.health.probes.enabled` | `MANAGEMENT_ENDPOINT_HEALTH_PROBES_ENABLED` | `true` | `runtime.properties` |
| `management.endpoint.health.group.liveness.include` | `MANAGEMENT_ENDPOINT_HEALTH_GROUP_LIVENESS_INCLUDE` | `livenessState` | `runtime.properties` |
| `management.endpoint.health.group.readiness.include` | `MANAGEMENT_ENDPOINT_HEALTH_GROUP_READINESS_INCLUDE` | `readinessState` | `runtime.properties` |
| `application.basic.auth.username` | `APPLICATION_BASIC_AUTH_USERNAME`, `BOL_BASIC_AUTH_USERNAME` | required, no default | `runtime.properties` |
| `application.basic.auth.password` | `APPLICATION_BASIC_AUTH_PASSWORD`, `BOL_BASIC_AUTH_PASSWORD` | required, no default | `runtime.properties` |
| `application.basic.auth.read.username` | `APPLICATION_BASIC_AUTH_READ_USERNAME`, `BOL_BASIC_AUTH_READ_USERNAME` | required, no default | `runtime.properties` |
| `application.basic.auth.read.password` | `APPLICATION_BASIC_AUTH_READ_PASSWORD`, `BOL_BASIC_AUTH_READ_PASSWORD` | required, no default | `runtime.properties` |
| `application.cors.allowed-origins` | `APPLICATION_CORS_ALLOWEDORIGINS`, `BOL_CORS_ALLOWED_ORIGINS` | empty: no cross-origin access | `common.properties` |
| `spring.servlet.multipart.max-file-size` | `SPRING_SERVLET_MULTIPART_MAXFILESIZE`, `REQUEST_MAX_FILE_SIZE` | `10MB` | `runtime.properties` |
| `spring.servlet.multipart.max-request-size` | `SPRING_SERVLET_MULTIPART_MAXREQUESTSIZE`, `REQUEST_MAX_SIZE` | `10MB` | `runtime.properties` |
| `spring.mvc.async.request-timeout` | `SPRING_MVC_ASYNC_REQUESTTIMEOUT` | `30m` | `runtime.properties` |
| `s4.task.list.week-day` | `S4_TASK_LIST_WEEKDAY` | empty: no slot tasks | `runtime.properties` |
| `s4.task.list.every-day` | `S4_TASK_LIST_EVERYDAY` | empty: no slot tasks | `runtime.properties` |
| `s4.statistics.tables.exclude` | `S4_STATISTICS_TABLES_EXCLUDE`, `STATISTICS_TABLES_EXCLUDE` | empty: statistics for every table | `runtime.properties` |
| `kafka.producer.batch.size` | `KAFKA_PRODUCER_BATCH_SIZE` | `500`: records per Kafka send of delta and full loads | `generated.properties` |
| `spring.kafka.properties.schema.registry.url` | `SPRING_KAFKA_PROPERTIES_SCHEMA_REGISTRY_URL`, `SCHEMA_REGISTRY_URL` | empty: required in every role; start-up fails naming it. The local stack answers on `http://localhost:8081` | `common.properties` |
| `spring.kafka.properties.auto.register.schemas` | `SPRING_KAFKA_PROPERTIES_AUTO_REGISTER_SCHEMAS` | `true` | `common.properties` |
| `spring.kafka.properties.specific.avro.reader` | `SPRING_KAFKA_PROPERTIES_SPECIFIC_AVRO_READER` | `true` | `common.properties` |
| `spring.kafka.bootstrap-servers` | `SPRING_KAFKA_BOOTSTRAPSERVERS`, `KAFKA_BOOTSTRAP_SERVERS` | empty: required in every role; start-up fails naming it. The local stack of `bol-app/docker-compose.yml` answers on `localhost:9092` | `common.properties` |
| `spring.kafka.producer.compression-type` | `SPRING_KAFKA_PRODUCER_COMPRESSIONTYPE` | `zstd` | `common.properties` |
| `spring.kafka.producer.value-serializer` | `SPRING_KAFKA_PRODUCER_VALUESERIALIZER` | `io.confluent.kafka.serializers.KafkaAvroSerializer` | `common.properties` |
| `spring.kafka.producer.acks` | `SPRING_KAFKA_PRODUCER_ACKS` | `all` | `common.properties` |
| `jco.client.client` | `JCO_CLIENT_CLIENT` | required, no default | `common.properties` |
| `jco.client.user` | `JCO_CLIENT_USER` | required, no default | `common.properties` |
| `jco.client.passwd` | `JCO_CLIENT_PASSWD` | required, no default | `common.properties` |
| `jco.client.lang` | `JCO_CLIENT_LANG` | `en` | `common.properties` |
| `jco.client.sysnr` | `JCO_CLIENT_SYSNR` | required, no default | `common.properties` |
| `jco.client.ashost` | `JCO_CLIENT_ASHOST` | required, no default | `common.properties` |
| `jco.client.r3name` | `JCO_CLIENT_R3NAME` | `S4H` | `common.properties` |
| `jco.client.snc_mode` | `JCO_CLIENT_SNC_MODE` | empty: not sent, the connection runs without SNC; `1` turns SNC on (see SNC below) | `common.properties` |
| `jco.client.snc_partnername` | `JCO_CLIENT_SNC_PARTNERNAME` | empty: not sent; the SNC name of the SAP server, e.g. `p:CN=...` | `common.properties` |
| `jco.client.snc_qop` | `JCO_CLIENT_SNC_QOP` | empty: not sent (JCo's own default applies); SNC quality of protection | `common.properties` |
| `jco.client.snc_myname` | `JCO_CLIENT_SNC_MYNAME` | empty: not sent; the SNC name of this client | `common.properties` |
| `jco.client.snc_lib` | `JCO_CLIENT_SNC_LIB` | empty: not sent; path of the SNC library on the host or in the image | `common.properties` |
| `jco.client.snc_sso` | `JCO_CLIENT_SNC_SSO` | empty: not sent (JCo's own default applies); `0` turns off SNC single sign-on | `common.properties` |
| `jco.destination.pool_capacity` | `JCO_DESTINATION_POOL_CAPACITY`, `JCO_POOL_CAPACITY` | `12`: idle connections kept open, one per delta scheduler thread (`SCHEDULER_POOL_SIZE` defaults to `12`) | `common.properties` |
| `jco.destination.peak_limit` | `JCO_DESTINATION_PEAK_LIMIT`, `JCO_PEAK_LIMIT` | `24`: most connections open at once, twice the pool capacity as headroom for full loads and REST-triggered calls beside the deltas | `common.properties` |
| `sap.package-size-bytes` | `SAP_PACKAGESIZEBYTES`, `SAP_PACKAGE_SIZE` | `10000000` | `common.properties` |
| `logging.level.org.springframework.security` | `LOGGING_LEVEL_ORG_SPRINGFRAMEWORK_SECURITY` | `error` | `common.properties` |
| `springdoc.swagger-ui.path` | `SPRINGDOC_SWAGGERUI_PATH` | `/swagger-ui.html` | `common.properties` |
| `springdoc.show-actuator` | `SPRINGDOC_SHOWACTUATOR` | `true` | `common.properties` |
| `springdoc.api-docs.path` | `SPRINGDOC_APIDOCS_PATH` | `/api-docs` | `common.properties` |
| `management.endpoints.web.exposure.include` | `MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE` | `health,info,prometheus` | `common.properties` |
| `management.endpoint.metrics.enabled` | `MANAGEMENT_ENDPOINT_METRICS_ENABLED` | `true` | `common.properties` |
| `management.endpoint.prometheus.enabled` | `MANAGEMENT_ENDPOINT_PROMETHEUS_ENABLED` | `true` | `common.properties` |
| `management.prometheus.metrics.export.enabled` | `MANAGEMENT_PROMETHEUS_METRICS_EXPORT_ENABLED` | `true` | `common.properties` |
| `jco.client.group` | `JCO_CLIENT_GROUP` | empty: the logon group of the message-server logon with profile `ms` | `application-ms.properties` |
| `jco.client.msserv` | `JCO_CLIENT_MSSERV` | required with profile `ms` (message-server service, e.g. `3600`), no default | `application-ms.properties` |
| `jco.client.mshost` | `JCO_CLIENT_MSHOST` | required with profile `ms` (message-server logon), no default | `application-ms.properties` |
| `odp.connection.wait.ms` | `ODP_CONNECTION_WAIT_MS` | `120000`: how long a caller waits for the SAP connection to open before the ODP call fails, in milliseconds | `generated.properties` |
| `odp.load.lock-wait` | `ODP_LOAD_LOCKWAIT` | `PT30M`: how long a load waits for its table lock (see Load deadlines) | `generated.properties` |

Both basic-auth pairs must be set, the operator pair `BOL_BASIC_AUTH_USERNAME` / `BOL_BASIC_AUTH_PASSWORD` and the read pair `BOL_BASIC_AUTH_READ_USERNAME` / `BOL_BASIC_AUTH_READ_PASSWORD`: their defaults are empty, and the application does not start when any of the four is empty or blank (whitespace only); the start-up error names the missing variable and never shows a value. The two usernames must differ; the user store refuses a duplicate name and start-up fails. The SAP connection (`JCO_CLIENT_ASHOST`, `JCO_CLIENT_CLIENT`, `JCO_CLIENT_SYSNR`, `JCO_CLIENT_USER`, `JCO_CLIENT_PASSWD`) has empty defaults as well and is needed by every service that reads from SAP. With `ODP_SERVICES_ENABLED=true` the application checks the SAP settings at start-up, before any JCo call, and stops with a message naming each empty variable among `JCO_CLIENT_CLIENT`, `JCO_CLIENT_USER`, `JCO_CLIENT_PASSWD`, `JCO_CLIENT_SYSNR` and the logon host: `JCO_CLIENT_ASHOST`, or with profile `ms` `JCO_CLIENT_MSHOST` and `JCO_CLIENT_MSSERV` (`JCO_CLIENT_GROUP` may stay empty). The message never shows a value. With ODP services off the check does not run.

SNC. Without SNC the SAP user, the password and the extracted data travel as plain RFC, protected only by the network (VPN, private link). Production should turn SNC on: set `JCO_CLIENT_SNC_MODE=1`, `JCO_CLIENT_SNC_PARTNERNAME` (the SNC name of the SAP server), `JCO_CLIENT_SNC_QOP` (quality of protection, as agreed with the SAP Basis team) and `JCO_CLIENT_SNC_LIB` (the path of the SNC library, which must be present on the host or in the image), and `JCO_CLIENT_SNC_MYNAME` when the client's own SNC name has to be given. Each SNC variable that is set reaches the JCo destination; one left empty is not sent.

Actuator: only `health`, `info` and `prometheus` are exposed over the web. `/actuator/health` and `/actuator/health/**` (the liveness and readiness probes) answer without credentials. `/actuator/health/liveness` contains `livenessState` and `/actuator/health/readiness` contains `readinessState`. `info`, `prometheus` and every other `/actuator/**` path need a login with either basic-auth credential (read or operator), so a Prometheus scrape job of `/actuator/prometheus` needs `basic_auth` configured, best with the read user (`BOL_BASIC_AUTH_READ_USERNAME` / `BOL_BASIC_AUTH_READ_PASSWORD`).

Access rules. Every path needs a login unless listed as open; the open paths are `/actuator/health`, `/actuator/health/**` and `/error`. Two credentials, two roles:

- The read credential (`BOL_BASIC_AUTH_READ_USERNAME` / `BOL_BASIC_AUTH_READ_PASSWORD`, role `READ`) may send `GET` to `/api/**`; any other method there answers 403.
- The operator credential (`BOL_BASIC_AUTH_USERNAME` / `BOL_BASIC_AUTH_PASSWORD`, role `OPERATOR`) may send every method to `/api/**`, `GET` included: resets, full loads, CSV import and view creation.
- Every other path that needs a login (`/actuator/**` outside the health probes, Swagger UI, the OpenAPI document) accepts either credential.

Browser requests: a state-changing request (`POST`, `PUT`, `DELETE`, `PATCH`) is refused with 403, before any handler runs, unless it carries a marker a cross-site form cannot set: a non-blank `X-Requested-With` header (any value; `XMLHttpRequest` is the usual one) or `Content-Type: application/json` (parameters such as `charset` allowed). With curl add `-H 'X-Requested-With: XMLHttpRequest'`, as the examples below do. A multipart CSV import (`POST /api/odp/views/<TABLE>/importCsv`) needs the header as well, because a cross-site form can send multipart. Swagger UI sends it on its own: the OpenAPI document declares the header `X-Requested-With` on every state-changing operation, and "Try it out" prefills its field with `XMLHttpRequest`.

Without credentials, a request is answered 401 with a `WWW-Authenticate: Basic` challenge, so a browser opens its login dialog; a request that carries `X-Requested-With: XMLHttpRequest` (a script's call) gets the same 401 with `WWW-Authenticate: Basic` (the product's `BasicAuthEntryPoint` makes no exception for it), so a browser may open its login dialog for a script's call too.

Swagger UI (`/swagger-ui.html`) and the OpenAPI document (`/api-docs`) need a login with either credential. The properties `springdoc.api-docs.enabled` and `springdoc.swagger-ui.enabled` (environment `SPRINGDOC_API_DOCS_ENABLED` and `SPRINGDOC_SWAGGER_UI_ENABLED`, default `true`) turn them off per role: set both to `false` on a service whose API should not be described, and the two paths answer 404.

XSD of a view: `GET /api/odp/views/<VIEW>/xsd` takes the ODP view name with its `$E` suffix, as `GET /api/odp/views` lists it (for example `ZVCI<TABLE>$E`, case ignored); a name that is not the view of a table of the catalog answers 404 and does not reach SAP.

CORS: `/api/**` answers cross-origin browser requests only from the origins listed in `BOL_CORS_ALLOWED_ORIGINS` (comma-separated, exact scheme, host and port, e.g. `https://app.example.org`), with credentials allowed. Empty (the default) refuses every cross-origin request with 403; same-origin calls and clients that send no `Origin` header (curl, other services) are unaffected. `*` is not accepted: the application then fails at start-up.

Roles. One image runs in several roles; a role is a set of values for these flags:

- `S4_SCHEDULER_ENABLED` creates the schedulers of the S/4 loads (the slot scheduler and the delta scheduler, one task per S/4 view).
- `SCHEDULERS_ENABLED`: when `false`, the tasks of the delta scheduler and the slot scheduler return without work.
- `ODP_SERVICES_ENABLED` creates the ODP connection to SAP (connector, data providers, XSD reader, coordinator), the table beans (service, producer, repository, key extractor and SerDes configuration of each table), the S/4 REST controller (`/api/odp/**`) with its full loads (`POST /api/odp/tables/<TABLE>/full-loads`), and the maintenance controller (`/api/odp/maintenance`). `POST /api/odp/maintenance/views/<TABLE>/reset` resets the delta subscription of table `<TABLE>`, the one its loads use; `<TABLE>` is the table name (for example `T001`, without `ZVCI`), not the ODP name. An unknown table answers 400.
- `S4_TASK_LIST_WEEKDAY` and `S4_TASK_LIST_EVERYDAY` are the task lists of the S/4 slot scheduler. Entries `tables,slots,operations` are separated by `;` and values within a component by `|`; the operations are `delta`, `delta|delete`, `full` or `full|delete` (words in any order), and other operations are a bad entry; slots run from 0 to 47, slot n covering the half hour that starts n × 30 minutes after midnight Europe/Berlin time (0 is 00:00-00:30, 47 is 23:30-24:00), and each table needs a service; a `delta` entry for a table in `S4_FULL_LOAD_VIEW_LIST` is a bad entry, because those tables are loaded only in full; a bad entry fails startup, and the error names every bad entry of both lists.

Each of `S4_SCHEDULER_ENABLED`, `SCHEDULERS_ENABLED` and `ODP_SERVICES_ENABLED` takes `true` or `false` in any case; unset or empty is `false`. Any other value (`yes`, `on`, `1`, `0`, a value of spaces, a typo) fails start-up before any bean is created, and the error names each such variable with the value it holds.

An instance on which none of `S4_SCHEDULER_ENABLED`, `SCHEDULERS_ENABLED` and `ODP_SERVICES_ENABLED` is `true` has no role and fails start-up; the error names the three variables. One combination fails start-up as well, and its error names both variables:

- `S4_SCHEDULER_ENABLED=true` while `ODP_SERVICES_ENABLED` is not `true`: the S/4 schedulers load through the ODP services of their own instance.

Load deadlines. `odp.load.lock-wait` has no placeholder variable, so set it by its Spring Boot name (`ODP_LOAD_LOCKWAIT`) or as a `-D` system property. It is defined in `generated.properties`:

- `odp.load.lock-wait` (default `PT30M`): a load waits at most this long for its table lock, then logs one WARN naming the table and fails. A full load posted over REST (`POST /api/odp/tables/<TABLE>/full-loads`) is answered 202 at once and runs on the full-load pool; if the lock is not free within this wait, the load ends FAILED, read through `GET /api/odp/full-loads/<id>`. A request whose handler finds the table lock held (`TableLockedException`) is answered 409 Conflict (`ControllerExceptionHandler`).

The thread of a hung load is not interrupted: it keeps its SAP call and its table lock until SAP answers or the instance restarts.

Which role sets which value is kept in your deploy repo.

The root `.gitignore` ignores only the directory `bol-app/csv/`, so source packages named `csv` (for example `.../runtime/csv/`) are not ignored.

### Renamed settings

These keys were renamed to kebab-case with their unit and without typos. The old names are no longer read; every environment variable keeps working, and so does the Spring Boot name of a key whose only change is from camel case to kebab case (the Spring Boot name drops dashes and case alike); the Spring Boot names of the two keys with a typo change. A properties file or `-D` option of your own that still uses an old name must move to the new one:

- `application.sheduler.s4.fullLoadViewList` → `application.scheduler.s4.full-load-view-list` (`S4_FULL_LOAD_VIEW_LIST`)
- `package.size.killo.byte` → `sap.package-size-bytes` (`SAP_PACKAGE_SIZE`)
- `s4.task.list.weekDay` → `s4.task.list.week-day` (`S4_TASK_LIST_WEEKDAY`)
- `s4.task.list.everyDay` → `s4.task.list.every-day` (`S4_TASK_LIST_EVERYDAY`)
- `sap.retry.backoff.initialIntervalMs` → `sap.retry.backoff.initial-interval-ms`
- `sap.retry.backoff.maxIntervalMs` → `sap.retry.backoff.max-interval-ms`
- `sap.retry.maxAttempts` → `sap.retry.max-attempts` (`SAP_RETRY_MAX_ATTEMPTS`)

### Logging

One logging configuration, `bol-app/src/main/resources/logback-spring.xml`; `bol-adapter` ships none. Every line has this pattern:

```
%d{yyyy-MM-dd'T'HH:mm:ss.SSSxxx} %-5level [%thread] %logger{36} table=%X{table} loadId=%X{loadId} - %msg%n
```

A line therefore has the shape `<date>T<time>.<millis><+hh:mm> <LEVEL> [<thread>] <logger> table=<table> loadId=<load id> - <message>`. The time is ISO-8601 with milliseconds and the zone offset; the offset is always written as `+hh:mm`, `+00:00` in UTC rather than `Z`.

`table` and `loadId` come from the logging context (MDC) of a load: they are set for the whole of every load of a table (slot full load, slot delta, REST full load) and cleared when it ends, and they also reach the line the Kafka producer writes on its own thread when a send of the load fails. A load without a load id (a delta, a full load started through REST) sets `table` only, and the line reads `loadId=` with nothing after it; a line outside a load reads `table= loadId=`.

Output goes to stdout only. To also write a file, add the profile `file` to `SPRING_PROFILES_ACTIVE` (for example `SPRING_PROFILES_ACTIVE=ms,file`): lines then go to `${LOG_PATH:-./logs}/app.log` as well (`LOGGING_FILE_PATH`, the property `logging.file.path`, sets `LOG_PATH`), rolled daily or at 10MB into `archived/app-<date>.<n>.log.zip` beside it, keeping 60 days and at most 1GB of archives. No profile writes a line to two files. A deployment that read `./logs/app.log` before needs the `file` profile now.

Levels: the root logger is at INFO. `org.apache.kafka` and `io.confluent.kafka` are at WARN, so broker, rebalance and serializer warnings appear. A noisy logger is muted by name only, with the reason in a comment beside it.

## Rotating credentials

Concerns: `bol-app`, `bol-common`, `bol-adapter`

Three credentials are read from environment variables when an instance starts: the two basic-auth pairs and the SAP password. No instance reads them again while it runs, so a new value takes effect at the next start. The steps below name variables only; `<...>` marks a value you supply. No value belongs in a file of this repo.

### API basic auth

- Where: the operator pair `BOL_BASIC_AUTH_USERNAME` / `BOL_BASIC_AUTH_PASSWORD` and the read pair `BOL_BASIC_AUTH_READ_USERNAME` / `BOL_BASIC_AUTH_READ_PASSWORD`, `runtime.properties`. Every instance needs both pairs, whatever its role.
- Restart: yes, every instance. The two users are built once, when the application context starts (`BasicWebSecurityConfigurerAdapter.userDetailsService` in `bol-common`), and kept in memory.
- Order: rotate one pair at a time; the other pair keeps working throughout. 1. Set the new value of the pair on every instance. 2. Restart each instance; from its restart on, that instance accepts only the new value and answers the old one with 401. 3. Hand the new value to the callers of that credential (operators for the operator pair, read-only consumers for the read pair).

### SAP password

- Where: `JCO_CLIENT_PASSWD`, the password of the SAP user `JCO_CLIENT_USER`, `common.properties`. Only instances that call SAP need it: those with `ODP_SERVICES_ENABLED` or `S4_SCHEDULER_ENABLED` set to `true`.
- Restart: yes, every instance that calls SAP.
- Order: 1. Pick a window with no slot load running (the slots are set in `S4_TASK_LIST_WEEKDAY` and `S4_TASK_LIST_EVERYDAY`). 2. Change the user's password in SAP. 3. Set `JCO_CLIENT_PASSWD` to it on every instance that calls SAP. 4. Restart those instances at once. Between steps 2 and 4 every load and every SAP call through REST fails at logon, and repeated failed logons can lock the SAP user under the system's logon policy; keep the gap short.

## Metrics

Concerns: `bol-adapter`, `bol-app`

bol publishes its own Micrometer meters next to the Spring Boot ones on `/actuator/prometheus`. The scrape needs the API's basic-auth user (see "Actuator" under "Configuration, roles and environment variables"). The meters are registered in Micrometer's global registry, which Spring Boot joins to the Prometheus registry; a meter appears after its first event, so a table that has not loaded yet since start-up has no `bol.load.*` series. `bol.load.rows` exists from the first successful load of a table, a load of 0 rows included.

Every load, slot full, slot delta, scheduler delta and REST full load (`POST /api/odp/tables/<TABLE>/full-loads`, or its deprecated alias `PUT /api/odp/views/<TABLE>/fullLoad`), records its load meters once. Tag `table` is the SAP table name without the `NSDM_V_` prefix (for example `MCHB`), for every bol meter, `bol.send.failures` included; a missing name is `unknown`. Tag `mode` is `FULL` or `DELTA`.

| Meter | Prometheus name | Type | Tags | Meaning |
|---|---|---|---|---|
| `bol.load.rows` | `bol_load_rows_total` | counter | `table`, `mode` | Rows a load sent to Kafka, added when the load ends without an exception; registered at the first load that ends without an exception, 0 rows included |
| `bol.load.duration` | `bol_load_duration_seconds` (`_count`, `_sum`, `_max`) | timer | `table`, `mode`, `outcome` | Duration of each load: the whole extraction, closing the extractor included; `outcome` is `success` (rows sent), `empty` (ended without an exception, 0 rows) or `failure` (threw) |
| `bol.load.failures` | `bol_load_failures_total` | counter | `table`, `mode` | Loads that threw |
| `bol.load.last.success` | `bol_load_last_success` | gauge | `table`, `mode` | Epoch seconds of the last load that ended without an exception (`success` or `empty`); 0 before the first one; a failed load leaves it unchanged |
| `bol.load.in.progress` | `bol_load_in_progress` | gauge | `table`, `mode` | 1 while a load of the table in that mode runs, else 0 |
| `bol.send.failures` | `bol_send_failures_total` | counter | `table` | Kafka sends the producer callback reported as failed; `table` as in the load meters |

What an operator alerts on: an increase of `bol_load_failures_total` or of `bol_load_duration_seconds_count{outcome="failure"}` (a load threw); `bol_load_duration_seconds_count{outcome="empty"}` for a table that should deliver rows on every load; `time() - bol_load_last_success` above the table's expected load interval (the gauge is 0 until the first success, so this also fires for a table that never loaded since start-up); `bol_load_in_progress` at 1 for longer than a load takes (a hung load); any increase of `bol_send_failures_total`. The meters are kept in memory: a restart resets the counters and the gauges.

## API reference

Every endpoint `bol-app` maps, one row each; `ApiReferenceTest` fails when a mapping has no row, a row names no mapping, or a row's `curl` sends another method or path, or a row's Status codes differ from its handler's `@ApiResponse` codes. The Swagger UI is at `/swagger-ui.html` and the OpenAPI document at `/api-docs`, both behind the login. Every route answers `401` without credentials; the operator credential reaches every route, the read credential the `GET` routes only. Writes (`POST`, `PUT`) carry the header `X-Requested-With: XMLHttpRequest`, or are refused by the CSRF check. Placeholders: `<host>`, `<user>`, `<password>`, `<TABLE>` (a listed table name), `<VIEW>` (an SAP view name), `<id>` (the id from a `202` answer), `<search>`, `<isMaster>` (`true` or `false`), `<file>`. Deprecated aliases answer as their new route does (see "REST routes: old and new" below). A status code listed for a row is one the route answers besides `401`. Every error answers the problem body of "REST API responses" above.

| Method | Path | Effect | Status codes | Example |
|---|---|---|---|---|
| POST | `/api/odp/tables/{tableName}/full-loads` | Starts a full load of the table in the background on the full-load pool; a load takes minutes to hours. Answers at once with the load's status and its status URL `/api/odp/full-loads/<id>` in `Location`; 400 for an unknown table, 409 while a load of the table is queued or running, 503 when the full-load queue is full or the full-load executor is stopping | 202, 400, 409, 500, 503 | `curl -u <user>:<password> -X POST -H 'X-Requested-With: XMLHttpRequest' 'https://<host>/api/odp/tables/<TABLE>/full-loads'` |
| PUT | `/api/odp/views/{tableName}/fullLoad` | Deprecated alias of `POST /api/odp/tables/{tableName}/full-loads`; its `Location` names `/api/odp/fullLoads/<id>` | 202, 400, 409, 500, 503 | `curl -u <user>:<password> -X PUT -H 'X-Requested-With: XMLHttpRequest' 'https://<host>/api/odp/views/<TABLE>/fullLoad'` |
| GET | `/api/odp/full-loads/{id}` | Reads the status of a full load: QUEUED, RUNNING, DONE with `records`, FAILED with `cause`; 404 when no load has the id or its finished status is no longer kept | 200, 400, 404, 500 | `curl -u <user>:<password> 'https://<host>/api/odp/full-loads/<id>'` |
| GET | `/api/odp/fullLoads/{id}` | Deprecated alias of `GET /api/odp/full-loads/{id}` | 200, 400, 404, 500 | `curl -u <user>:<password> 'https://<host>/api/odp/fullLoads/<id>'` |
| GET | `/api/odp/views` | Lists the ODP views SAP offers per table, with the tables whose call failed; one SAP call per table (see "Listing all views" below) | 200, 500, 502, 503 | `curl -u <user>:<password> 'https://<host>/api/odp/views'` |
| GET | `/api/odp/tables/{tableName}/view` | Reads the ODP view of the table and its description from SAP | 200, 400, 500, 502, 503 | `curl -u <user>:<password> 'https://<host>/api/odp/tables/<TABLE>/view'` |
| GET | `/api/odp/tables` | Lists the S/4 tables this instance serves | 200, 500 | `curl -u <user>:<password> 'https://<host>/api/odp/tables'` |
| GET | `/api/odp/tables?search` | Searches the SAP tables whose name matches `search`, with their descriptions; one SAP call | 200, 500, 502, 503 | `curl -u <user>:<password> 'https://<host>/api/odp/tables?search=<search>'` |
| GET | `/api/odp/tables/{searchString}` | Deprecated alias of `GET /api/odp/tables?search=<search>` | 200, 500, 502, 503 | `curl -u <user>:<password> 'https://<host>/api/odp/tables/<search>'` |
| POST | `/api/odp/tables/{tableName}/view` | Creates the SAP view of the table, synchronously; `master=true` or `false` picks a master-data or transactional view, absent the table's type decides | 200, 400, 500, 502, 503 | `curl -u <user>:<password> -X POST -H 'X-Requested-With: XMLHttpRequest' 'https://<host>/api/odp/tables/<TABLE>/view?master=<isMaster>'` |
| POST | `/api/odp/views/{tableName}` | Deprecated alias of `POST /api/odp/tables/{tableName}/view` without `master` | 200, 400, 500, 502, 503 | `curl -u <user>:<password> -X POST -H 'X-Requested-With: XMLHttpRequest' 'https://<host>/api/odp/views/<TABLE>'` |
| POST | `/api/odp/views/{tableName}/{isMaster}` | Deprecated alias of `POST /api/odp/tables/{tableName}/view?master=<isMaster>` | 200, 400, 500, 502, 503 | `curl -u <user>:<password> -X POST -H 'X-Requested-With: XMLHttpRequest' 'https://<host>/api/odp/views/<TABLE>/<isMaster>'` |
| POST | `/api/odp/views/createAlt` | Deprecated alias of `POST /api/odp/tables/{tableName}/view?master=<isMaster>`, both as query parameters | 200, 400, 500, 502, 503 | `curl -u <user>:<password> -X POST -H 'X-Requested-With: XMLHttpRequest' 'https://<host>/api/odp/views/createAlt?tableName=<TABLE>&isMaster=<isMaster>'` |
| GET | `/api/odp/tables/{tableName}/xsd` | Serves the XSD of the table's view as SAP describes it, as an octet stream | 200, 400, 500, 502, 503 | `curl -u <user>:<password> 'https://<host>/api/odp/tables/<TABLE>/xsd'` |
| GET | `/api/odp/views/{viewName}/xsd` | Serves the XSD of one configured view as SAP describes it; 404 for a view no table is configured with, SAP is not called then | 200, 400, 404, 500, 502, 503 | `curl -u <user>:<password> 'https://<host>/api/odp/views/<VIEW>/xsd'` |
| GET | `/api/odp/tables/{tableName}/record-count` | Counts the table's records in SAP, optionally filtered by one `field`, `operator` and `value`; a free-form `filter` is refused with 400 | 200, 400, 500, 502, 503 | `curl -u <user>:<password> 'https://<host>/api/odp/tables/<TABLE>/record-count'` |
| GET | `/api/odp/views/{tableName}/recordCount` | Deprecated alias of `GET /api/odp/tables/{tableName}/record-count` | 200, 400, 500, 502, 503 | `curl -u <user>:<password> 'https://<host>/api/odp/views/<TABLE>/recordCount'` |
| GET | `/api/odp/views/xsd` | Answers with `xsd.zip`, written while it is built, holding the XSD of every configured view, fetched from SAP one view after the other; takes as long as one SAP call per view; a view whose XSD cannot be read answers 502 while nothing is sent yet and cuts the response after that | 200, 500, 502, 503 | `curl -u <user>:<password> -o xsd.zip 'https://<host>/api/odp/views/xsd'` |
| POST | `/api/odp/tables/{tableName}/resets` | Resets the table's ODP delta subscription, synchronously; 409 while a load holds the table | 200, 400, 409, 500, 502, 503 | `curl -u <user>:<password> -X POST -H 'X-Requested-With: XMLHttpRequest' 'https://<host>/api/odp/tables/<TABLE>/resets'` |
| POST | `/api/odp/views/{tableName}/reset` | Deprecated alias of `POST /api/odp/tables/{tableName}/resets` | 200, 400, 409, 500, 502, 503 | `curl -u <user>:<password> -X POST -H 'X-Requested-With: XMLHttpRequest' 'https://<host>/api/odp/views/<TABLE>/reset'` |
| POST | `/api/odp/tables/resets` | **Destructive:** resets the ODP delta subscription of every listed table in the background, one table after the other; answers 202 with the run's status and its status URL `/api/odp/operations/<id>`; deletes no rows downstream; 409 while a reset of all tables is queued or running | 202, 409, 500, 503 | `curl -u <user>:<password> -X POST -H 'X-Requested-With: XMLHttpRequest' 'https://<host>/api/odp/tables/resets'` |
| POST | `/api/odp/views/resetAll` | **Destructive:** deprecated alias of `POST /api/odp/tables/resets`: resets the delta subscription of every listed table in the background; deletes no rows downstream | 202, 409, 500, 503 | `curl -u <user>:<password> -X POST -H 'X-Requested-With: XMLHttpRequest' 'https://<host>/api/odp/views/resetAll'` |
| GET | `/api/odp/operations/{id}` | Reads the status of a reset of all tables or a creation of all views (see "Bulk operations and their status"); 404 when no operation has the id or its finished status is no longer kept | 200, 400, 404, 500 | `curl -u <user>:<password> 'https://<host>/api/odp/operations/<id>'` |
| POST | `/api/odp/tables/{tableName}/records` | Imports an uploaded `;`-separated CSV file with a header row (multipart part `file`) into the table's topic, in chunks of `csv.file.batch.size` rows; answers once every row is sent; 400 for a missing, empty or unreadable file, 413 for an upload over the size limit, 503 when a send fails (chunks sent before it stay sent) | 200, 400, 413, 500, 503 | `curl -u <user>:<password> -X POST -H 'X-Requested-With: XMLHttpRequest' -F 'file=@<file>.csv' 'https://<host>/api/odp/tables/<TABLE>/records'` |
| POST | `/api/odp/views/{tableName}/importCsv` | Deprecated alias of `POST /api/odp/tables/{tableName}/records` | 200, 400, 413, 500, 503 | `curl -u <user>:<password> -X POST -H 'X-Requested-With: XMLHttpRequest' -F 'file=@<file>.csv' 'https://<host>/api/odp/views/<TABLE>/importCsv'` |
| POST | `/api/odp/views` | Creates the SAP view of every listed S/4 table in the background; answers 202 with the run's status and its status URL `/api/odp/operations/<id>`; 409 while a creation of all views is queued or running | 202, 409, 500, 503 | `curl -u <user>:<password> -X POST -H 'X-Requested-With: XMLHttpRequest' 'https://<host>/api/odp/views'` |
| POST | `/api/odp/maintenance/views/{name}/reset` | Resets the delta subscription of the table `name` (without the `ZVCI` prefix) that its loads use, synchronously; 400 when no ODP service serves the table | 200, 400, 409, 500, 502, 503 | `curl -u <user>:<password> -X POST -H 'X-Requested-With: XMLHttpRequest' 'https://<host>/api/odp/maintenance/views/<TABLE>/reset'` |

### Listing all views

`GET /api/odp/views` calls SAP (`ZGET_CDS_VIEW`) once for every table of the catalog; a table whose call fails does not end the request. The answer is one JSON object:

```json
{
  "views": [
    {"view": "ZVCI<TABLE>", "abapView": "<ABAP view>", "tableName": "<TABLE>", "description": "<description>"}
  ],
  "failures": [
    {"tableName": "<TABLE>", "kind": "SAP_ERROR", "message": "<message>"}
  ]
}
```

`views` holds the views of the tables that answered; a table SAP knows no view for adds none. `failures` holds one entry per table whose call failed, with its `kind`:

| `kind` | Cause | `message` |
|---|---|---|
| `SAP_ERROR` | SAP answered the call with an error | the error as the `502` problem answers it |
| `SAP_UNREACHABLE` | the SAP connection is down | the error as the `503` problem answers it |
| `MISSING_FUNCTION_MODULE` | SAP lacks the function module `ZGET_CDS_VIEW` | `SAP function module ZGET_CDS_VIEW not found (table <TABLE>)` |
| `OTHER` | any other error | `Unexpected error` |

Status: `200` while at least one table answered, with both lists (both empty when the table list is empty). When every table failed, the route answers the first table's failure as every route does: `502` for a SAP error, `503` while SAP cannot be reached, `500` for a missing function module, a SAP connection that is not open yet, or any other error; an outage still reads as an outage.

## REST routes: old and new

Every action has one resource-style route: nouns under `/api/odp/tables/<TABLE>`, the verb from the HTTP method. The old routes stay as aliases that answer as their new route does and carry the header `Deprecation: @1795392000` (RFC 9745: deprecated since 2026-11-23 UTC); the new routes carry none. Request scripts move to the new route; the old ones go in a later release. A full load accepted on the old route names its status under the old `/api/odp/fullLoads/<id>`, on the new route under `/api/odp/full-loads/<id>`. Unchanged, because they are nouns already: `GET /api/odp/views`, `GET /api/odp/tables`, `GET /api/odp/tables/<TABLE>/view`, `GET /api/odp/tables/<TABLE>/xsd`, `GET /api/odp/views/<VIEW>/xsd`, `GET /api/odp/views/xsd`, `POST /api/odp/views` and `GET /api/odp/operations/<id>`.

| Old route (deprecated) | New route |
|---|---|
| `PUT /api/odp/views/<TABLE>/fullLoad` | `POST /api/odp/tables/<TABLE>/full-loads` |
| `GET /api/odp/fullLoads/<id>` | `GET /api/odp/full-loads/<id>` |
| `GET /api/odp/tables/<search>` | `GET /api/odp/tables?search=<search>` |
| `POST /api/odp/views/<TABLE>` | `POST /api/odp/tables/<TABLE>/view` |
| `POST /api/odp/views/<TABLE>/<isMaster>` | `POST /api/odp/tables/<TABLE>/view?master=<isMaster>` |
| `POST /api/odp/views/createAlt?tableName=<TABLE>&isMaster=<isMaster>` | `POST /api/odp/tables/<TABLE>/view?master=<isMaster>` |
| `GET /api/odp/views/<TABLE>/recordCount` | `GET /api/odp/tables/<TABLE>/record-count` |
| `POST /api/odp/views/<TABLE>/reset` | `POST /api/odp/tables/<TABLE>/resets` |
| `POST /api/odp/views/resetAll` | `POST /api/odp/tables/resets` |
| `POST /api/odp/views/<TABLE>/importCsv (multipart)` | `POST /api/odp/tables/<TABLE>/records (multipart)` |

### Bulk operations and their status

Two endpoints act on many tables: `POST /api/odp/views` (creates the view of every listed table) and `POST /api/odp/tables/resets` (old route `POST /api/odp/views/resetAll`; resets the delta of every table). Each answers `202 Accepted` with the operation's status and runs in the background; the status is read at `GET /api/odp/operations/<id>`, which answers `200` with this body:

```json
{
  "id": "<id>",
  "operation": "reset-all",
  "state": "FAILED",
  "cause": "Reset failed for 1 of 2 tables: <TABLE> (<reason>)",
  "tables": [
    {"table": "<TABLE>", "state": "FAILED", "reason": "<reason>"},
    {"table": "<OTHER>", "state": "DONE"}
  ]
}
```

- `state` is `QUEUED` or `RUNNING` until the run ends, then `DONE` or `FAILED`.
- Every table is attempted, also after another table failed, so `tables` lists each table the run handled: `table`, `state` (`DONE` or `FAILED`) and, for a `FAILED` table, `reason` (the error message).
- The run ends `DONE` only when every entry of `tables` is `DONE`; `outcome` then holds the summary (`<n> tables reset`, `<c> of <n> views created`, `<n> of <n> tables monitored`). When any table failed the run ends `FAILED` and `cause` names each failed table with its reason (`Reset failed for …`, `View creation failed for …`, `Monitoring failed for …`).
- A run that threw before it could list its tables ends `FAILED` with the message in `cause` and no `tables`.

A script that only checked for `200` on the old synchronous routes must now poll the status route and read `state`: the POST answers `202` and the status read `200` whether the run is `DONE` or `FAILED`.

## SAP-side Replay

Concerns: `bol-app` (`src/test/java/.../app/replay`, the sample recording in `src/test/resources/replay/sample/`)

The SAP-side Replay runs the ODP delta load of the sample table against recorded SAP answers, with no SAP system and no Docker. It replaces only the JCo repository and destination (answers come from the recorded call records) and Kafka (records are collected in memory). The mapping, key extraction, the producer and the service of the table run as they do in production. It needs SAP's native JCo library (see "SAP JCo"), and it runs in every `./mvnw test` of `bol-app` and of the root.

The recorded answers are the sample recording in `bol-app/src/test/resources/replay/sample/`: one directory per table, here `C_SALESORGANIZATIONDEX`, holding one JSON file per function-module call (`NNNN-RODPS_REPL_ODP_<call>.json`, holding the imports, exports and tables of the call), and `xsd/`, the XSD of the table's view.

- `OdpReplayTest`: the delta load of the sample table. It checks that each record's key and field values match the test's own reading of the recorded pages, that the inputs the load sets on each function module equal the recorded ones, and that the load stops on the no-more-data answer and closes its request. The sample's calls with every fetch page emptied must give no record and no error.
- `OdpReplaySingleTableTest`: single-table behaviours, all on the sample table. A row marked deleted gives a record with the deleted flag header. A key part with a leading blank gives a key different from the part without it. A full load attaches the load id header to every record. Records reach the producer in batches of the configured size, the last batch included. Reset uses the product's subscriber names. The last test checks the test itself: a changed cell in a recorded page must make the field comparison fail.

The package `bol-app/src/test/java/com/eadx/bol/odptokafka/app/replay` holds further Replay tests beside these two; the groups that follow are examples, not the full list: reset and maintenance (`MaintenanceResetReplayTest`), view creation (`ViewCreationReplayTest`), locks (`LoadLockTest`), error answers from SAP and JCo (`OdpReplayErrorTest`, `OdpEtReturnReplayTest`, `MissingFunctionModuleTest`), the JCo context and pointer of a load (`OdpLoadContextTest`, `OdpPointerLifecycleTest`, `OdpCloseReplayTest`), meters and the logging context (`LoadMetersReplayTest`, `MeterTableTagReplayTest`, `LoadMdcReplayTest`), and SAP values as they arrive in the record (`TextFlagReplayTest`, `InitialValueReplayTest`, `TimestampPrecisionReplayTest`; see "SAP initial values and timestamp precision" and "SAP flags"). The package is the list; this section does not repeat it.

A test that covers a checklist item carries its id in its display name, `L3-01` … `L3-18` as listed in `bol-coverage/checklist.txt`, `L3-15` withdrawn, so the Replay shows up in the `[checklist]` line.
