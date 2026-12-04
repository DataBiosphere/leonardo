import sbt._

object Dependencies {
  val scalaV = "2.13"

  val akkaV = "2.6.20"
  val akkaHttpV = "10.2.10"
  val scalaLoggingV = "3.9.5"
  val scalaTestV = "3.2.17"
  val http4sVersion = "1.0.0-M49"
  val slickV = "3.4.1"
  val guavaV = "32.1.3-jre"
  val bouncyCastleV = "1.87"
  val monocleV = "3.2.0"

  private val workbenchLibsHash = "2a3fbff"
  val serviceTestV = s"6.2-$workbenchLibsHash"
  val workbenchModelV = s"0.21-$workbenchLibsHash"
  val workbenchGoogleV = s"0.36-$workbenchLibsHash"
  val workbenchGoogle2V = s"1.1-$workbenchLibsHash"
  val workbenchOpenTelemetryV = s"0.10-$workbenchLibsHash"
  val workbenchOauth2V = s"0.12-$workbenchLibsHash"

  val excludeAkkaHttp = ExclusionRule(organization = "com.typesafe.akka", name = s"akka-http_${scalaV}")
  val excludeAkkaStream = ExclusionRule(organization = "com.typesafe.akka", name = s"akka-stream_${scalaV}")
  val excludeGuava = ExclusionRule(organization = "com.google.guava", name = "guava")
  val excludeWorkbenchMetrics = ExclusionRule(organization = "org.broadinstitute.dsde.workbench", name = s"workbench-metrics_${scalaV}")
  val excludeFindbugsJsr = ExclusionRule(organization = "com.google.code.findbugs", name = "jsr305")
  val excludeGoogleApiClient = ExclusionRule(organization = "com.google.api-client", name = "google-api-client")
  val excludeSlf4j = ExclusionRule(organization = "org.slf4j", name = "slf4j-api")
  val excludeTypesafeConfig = ExclusionRule(organization = "com.typesafe", name = "config")
  val excludeGoogleError = ExclusionRule(organization = "com.google.errorprone", name = "error_prone_annotations")
  val excludeHttpComponent = ExclusionRule(organization = "org.apache.httpcomponents", name = "httpclient")
  val excludeReactiveStream = ExclusionRule(organization = "org.reactivestreams", name = "reactive-streams")
  val excludeFirestore = ExclusionRule(organization = "com.google.cloud", name = s"google-cloud-firestore")
  val excludeSundrCodegen = ExclusionRule(organization = "io.sundr", name = s"sundr-codegen")
  val excludeStatsD = ExclusionRule(organization = "com.readytalk", name = s"metrics3-statsd")
  val excludeKms = ExclusionRule(organization = "com.google.cloud", name = s"google-cloud-kms")
  val excludeBigQuery = ExclusionRule(organization = "com.google.cloud", name = "google-cloud-bigquery")
  val excludeCloudBilling = ExclusionRule(organization = "com.google.cloud", name = "google-cloud-billing")
  val excludeOpenTelemetry = ExclusionRule(organization = "io.opentelemetry")

  val jose4j: ModuleID =  "org.bitbucket.b_c" % "jose4j" % "0.9.4"

  val logbackClassic: ModuleID =  "ch.qos.logback"              % "logback-classic" % "1.6.7"
  val scalaLogging: ModuleID =    "com.typesafe.scala-logging"  %% "scala-logging"  % scalaLoggingV
  val ficus: ModuleID =           "com.iheart"                  %% "ficus"          % "1.5.2"
  val enumeratum: ModuleID =      "com.beachape"                %% "enumeratum"     % "1.7.3"

  val akkaSlf4j: ModuleID =         "com.typesafe.akka" %% "akka-slf4j"           % akkaV
  val akkaHttp: ModuleID =          "com.typesafe.akka" %% "akka-http"            % akkaHttpV
  val akkaHttpSprayJson: ModuleID = "com.typesafe.akka" %% "akka-http-spray-json" % akkaHttpV
  val akkaStream: ModuleID = "com.typesafe.akka" %% "akka-stream" % akkaV
  val akkaTestKit: ModuleID =       "com.typesafe.akka" %% "akka-testkit"         % akkaV     % "test"
  val akkaHttpTestKit: ModuleID =   "com.typesafe.akka" %% "akka-http-testkit"    % akkaHttpV % "test"

  val scalaTest: ModuleID = "org.scalatest" %% "scalatest" % scalaTestV  % Test
  val scalaTestScalaCheck = "org.scalatestplus" %% "scalacheck-1-17" % s"${scalaTestV}.0" % Test // https://github.com/scalatest/scalatestplus-scalacheck
  val scalaTestMockito = "org.scalatestplus" %% "mockito-4-5" % "3.2.12.0" % Test // https://github.com/scalatest/scalatestplus-mockito
  val scalaTestSelenium =  "org.scalatestplus" %% "selenium-4-21" % "3.2.19.0" % Test // https://github.com/scalatest/scalatestplus-selenium

  // Exclude workbench-libs transitive dependencies so we can control the library versions individually.
  // workbench-google pulls in workbench-{util, model, metrics} and workbench-metrics pulls in workbench-util.
  val workbenchModel: ModuleID =        "org.broadinstitute.dsde.workbench" %% "workbench-model"    % workbenchModelV excludeAll (excludeGoogleError, excludeGuava)
  val workbenchGoogle: ModuleID =       "org.broadinstitute.dsde.workbench" %% "workbench-google"   % workbenchGoogleV excludeAll (
    excludeFindbugsJsr,
    excludeGoogleApiClient,
    excludeGoogleError,
    excludeHttpComponent,
    excludeGuava,
    excludeStatsD,
    excludeKms)
  val workbenchGoogle2: ModuleID =      "org.broadinstitute.dsde.workbench" %% "workbench-google2"  % workbenchGoogle2V excludeAll (
    excludeWorkbenchMetrics,
    excludeFindbugsJsr,
    excludeGoogleError,
    excludeHttpComponent,
    excludeFirestore,
    excludeKms,
    excludeBigQuery,
    excludeCloudBilling,
    excludeSundrCodegen,
    excludeGuava,
    excludeOpenTelemetry
  )

  val workbenchOauth2: ModuleID = "org.broadinstitute.dsde.workbench" %% "workbench-oauth2" % workbenchOauth2V
  val workbenchOauth2Tests: ModuleID = "org.broadinstitute.dsde.workbench" %% "workbench-oauth2" % workbenchOauth2V % "test" classifier "tests"
  val workbenchGoogleTest: ModuleID =   "org.broadinstitute.dsde.workbench" %% "workbench-google"   % workbenchGoogleV  % "test" classifier "tests" excludeAll (excludeGuava, excludeStatsD)
  val workbenchGoogle2Test: ModuleID =  "org.broadinstitute.dsde.workbench" %% "workbench-google2"  % workbenchGoogle2V % "test" classifier "tests" excludeAll (excludeGuava) //for generators
  val workbenchOpenTelemetry: ModuleID =     "org.broadinstitute.dsde.workbench" %% "workbench-opentelemetry" % workbenchOpenTelemetryV excludeAll (
    excludeGuava
  )

  val workbenchOpenTelemetryTest: ModuleID = "org.broadinstitute.dsde.workbench" %% "workbench-opentelemetry" % workbenchOpenTelemetryV % Test classifier "tests" excludeAll (excludeGuava)

  val slick: ModuleID =           "com.typesafe.slick"  %% "slick"                % slickV excludeAll (excludeTypesafeConfig, excludeReactiveStream)
  val hikariCP: ModuleID =        "com.typesafe.slick"  %% "slick-hikaricp"       % slickV excludeAll (excludeSlf4j)
  val mysql: ModuleID =           "mysql"               % "mysql-connector-java"  % "8.0.32"
  val liquibase: ModuleID =       "org.liquibase"       % "liquibase-core"        % "4.20.0"
  val sealerate: ModuleID =       "ca.mrvisser"         %% "sealerate"            % "0.0.6"
  val googleCloudNio: ModuleID =  "com.google.cloud"    % "google-cloud-nio"      % "0.127.7" % Test // brought in for FakeStorageInterpreter

  val circeYaml =         "io.circe"          %% "circe-yaml"           % "0.15.1"
  val http4sPrometheus = "org.http4s" %% "http4s-prometheus-metrics" % "1.0.0-M38"
  val http4sDsl =         "org.http4s"        %% "http4s-dsl"           % http4sVersion
  val http4sEmberClient = "org.http4s"        %% "http4s-ember-client"  % http4sVersion
  val http4sEmberServer = "org.http4s"        %% "http4s-ember-server"  % http4sVersion

  val guava: ModuleID =   "com.google.guava"  % "guava"                 % guavaV
  val bcprov: ModuleID  = "org.bouncycastle" % "bcprov-jdk18on" % bouncyCastleV
  val bcpkix: ModuleID  = "org.bouncycastle" % "bcpkix-jdk18on" % bouncyCastleV
  val bcutil: ModuleID  = "org.bouncycastle" % "bcutil-jdk18on" % bouncyCastleV
  val okHttp =            "com.squareup.okhttp3"  % "okhttp"            % "4.12.0"

  // Pinned at the versions previously resolved through workbench-google2's Kubernetes client,
  // so its removal does not downgrade them. commons-lang3 3.16+ is needed for RandomStringUtils.secureStrong().
  val commonsLang3: ModuleID =        "org.apache.commons"  % "commons-lang3"           % "3.17.0"
  val commonsCollections4: ModuleID = "org.apache.commons"  % "commons-collections4"    % "4.5.0"
  val protobufJava: ModuleID =        "com.google.protobuf" % "protobuf-java"           % "4.31.0"
  val snakeyaml: ModuleID =           "org.yaml"            % "snakeyaml"               % "2.4"
  val jakartaAnnotationApi: ModuleID = "jakarta.annotation" % "jakarta.annotation-api"  % "3.0.0"
  val swaggerAnnotations: ModuleID =  "io.swagger"          % "swagger-annotations"     % "1.6.16"

  val samV = "v0.0.448"

  def excludeJakartaActivationApi = ExclusionRule("jakarta.activation", "jakarta.activation-api")
  def excludeJakarta(m: ModuleID): ModuleID = m.excludeAll(excludeJakartaActivationApi)

  val sam = excludeJakarta("org.broadinstitute.dsde.workbench" %% "sam-client" % samV)

  val coreDependencies = List(
    jose4j,
    workbenchOauth2,
    workbenchOauth2Tests,
    scalaTest,
    slick,
    guava,
    workbenchModel,
    workbenchGoogle2,
    workbenchGoogle2Test,
    workbenchOpenTelemetry,
    workbenchOpenTelemetryTest,
    "net.logstash.logback" % "logstash-logback-encoder" % "7.4", // for structured logging in logback
    "dev.optics" %%  "monocle-core"  % monocleV,
    "dev.optics" %%  "monocle-macro" % monocleV,
    // using provided because `http` depends on `core`, and `http`'s `opencensus-exporter-trace-stackdriver`
    // brings in an older version of `pureconfig`
    "com.github.pureconfig" %% "pureconfig" % "0.17.4" % Provided,
    sealerate,
    enumeratum,
    circeYaml,
    http4sDsl,
    scalaTestScalaCheck,
    logbackClassic,
    sam,
    commonsLang3,
    commonsCollections4,
    protobufJava,
    snakeyaml,
    jakartaAnnotationApi,
    swaggerAnnotations
  )

  val httpDependencies = Seq(
    scalaLogging,
    ficus,
    enumeratum,
    akkaSlf4j,
    akkaHttp,
    akkaHttpSprayJson,
    akkaTestKit,
    akkaHttpTestKit,
    akkaStream,
    http4sPrometheus,
    http4sEmberClient,
    "de.heikoseeberger" %% "akka-http-circe" % "1.39.2" excludeAll(excludeAkkaHttp, excludeAkkaStream),
    hikariCP,
    workbenchGoogle,
    workbenchGoogleTest,
    googleCloudNio,
    mysql,
    liquibase,
    "com.github.sebruck" %% "opencensus-scala-akka-http" % "0.7.2",
    "com.auth0" % "java-jwt" % "4.4.0",
    // BouncyCastle for per-VM TLS cert generation at Galaxy VM provisioning time.
    // Added explicitly since bcprov/bcpkix were previously excluded as unused transitive deps.
    bcpkix,
    http4sEmberServer % Test,
    scalaTestSelenium,
    scalaTestMockito,
  )

  val workbenchServiceTest: ModuleID = "org.broadinstitute.dsde.workbench" %% "workbench-service-test" % serviceTestV % "test" classifier "tests" excludeAll (excludeGuava, excludeStatsD, excludeOpenTelemetry)
  val leonardoClient: ModuleID =  "org.broadinstitute.dsde.workbench" %% "leonardo-client" % "1.3.6-35973f1-SNAP"
  // You should not be using SSH functionality outside of the tests according to security team's guidance
  val ssh: ModuleID = "com.hierynomus" % "sshj" % "0.37.0" % "test"
  val googleCloudOSLogin = "com.google.cloud" % "google-cloud-os-login" % "2.2.7" % "test"

  // Pin all BouncyCastle artifacts to one version, including bcprov/bcutil that arrive transitively.
  val commonOverrides = List(bcprov, bcpkix, bcutil)

  val automationOverrides = List(
    guava,
    // semconv version to satisfy selenium:
    "io.opentelemetry.semconv" % "opentelemetry-semconv" % "1.29.0-alpha"
  )

  val automationDependencies = List(
    "com.fasterxml.jackson.module" %% "jackson-module-scala"   % "2.22.1" % "test",
    logbackClassic % "test",
    leonardoClient,
    ssh,
    googleCloudOSLogin,
    "com.typesafe.akka" %% "akka-http-core" % akkaHttpV,
    "com.typesafe.akka" %% "akka-stream-testkit" % akkaV % "test",
    "com.typesafe.akka" %% "akka-http" % akkaHttpV,
    "com.typesafe.akka" %% "akka-testkit" % akkaV % "test",
    "com.typesafe.akka" %% "akka-slf4j" % akkaV,
    "com.typesafe.scala-logging" %% "scala-logging" % scalaLoggingV,
    workbenchGoogle,
    workbenchGoogle2,
    workbenchServiceTest,
    googleCloudNio,
    akkaHttpSprayJson,
    scalaTest,
    scalaTestSelenium,
    scalaTestMockito,
    http4sEmberClient,
    http4sEmberServer % Test,
    okHttp % Test
  )

}
