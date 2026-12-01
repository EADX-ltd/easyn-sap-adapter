package com.eadx.bol.odptokafka.coverage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Drives the gate through {@link CoverageSummary#main(String[])} on a temporary reactor root: one module {@code mod}
 * (artifact {@code art}) at 100% lines, a checklist of two ids and hand-written surefire reports. The gate prints to
 * {@code System.out}; each test captures that stream, so the fixtures' {@code [gate]} and {@code [checklist]} lines stay
 * out of the build log, where they would read as the real gate's verdict.
 */
class CoverageSummaryTest {

    private static final String LIVE_L1_01 =
            "<testcase name=\"L1-01 first behaviour\" classname=\"fixture.Live\" time=\"0.0\"/>";
    private static final String LIVE_L1_02 =
            "<testcase name=\"L1-02 second behaviour\" classname=\"fixture.Live\" time=\"0.0\"/>";

    @TempDir
    Path root;

    private String[] args;

    private final ByteArrayOutputStream printed = new ByteArrayOutputStream();

    private PrintStream console;

    @BeforeEach
    void captureOutput() {
        console = System.out;
        System.setOut(new PrintStream(printed, true, StandardCharsets.UTF_8));
    }

    @AfterEach
    void restoreOutput() {
        System.setOut(console);
    }

    @BeforeEach
    void reactorRoot() throws IOException {
        Path csv = root.resolve("jacoco.csv");
        Files.write(csv, List.of("GROUP,LINE_MISSED,LINE_COVERED,BRANCH_MISSED,BRANCH_COVERED", "reactor/art,0,10,0,0"),
                StandardCharsets.UTF_8);
        Path gate = Files.createDirectories(root.resolve("gate"));
        Path checklist = gate.resolve("checklist.txt");
        Files.write(checklist, List.of("L1-01", "L1-02"), StandardCharsets.UTF_8);
        args = new String[] {csv.toString(), root.toString(), checklist.toString(), "80", "mod=art"};
    }

    @Test
    @DisplayName("a report whose test cases ran carries their ids and the gate passes")
    void freshReportCarriesItsIds() throws IOException {
        report("TEST-fixture.Live.xml", LIVE_L1_01, LIVE_L1_02);

        assertThatCode(() -> CoverageSummary.main(args)).doesNotThrowAnyException();
        assertThat(idsFound()).isEqualTo(List.of("L1-01", "L1-02"));
        assertThat(output()).contains("[checklist] missing: none", "[gate] ok").doesNotContain("stale report not read");
    }

    @Test
    @DisplayName("a test case aborted by an assumption carries no id")
    void abortedTestCaseCarriesNoId() throws IOException {
        report("TEST-fixture.Mixed.xml",
                "<testcase name=\"L1-01 first behaviour\" classname=\"fixture.Mixed\" time=\"0.0\">"
                        + "<skipped type=\"org.opentest4j.TestAbortedException\">"
                        + "<![CDATA[org.opentest4j.TestAbortedException: Assumption failed]]></skipped></testcase>",
                LIVE_L1_02);

        assertThatThrownBy(() -> CoverageSummary.main(args)).isInstanceOf(IllegalStateException.class)
                .hasMessage("coverage gate failed: checklist ids without a test: L1-01");
        assertThat(idsFound()).isEqualTo(List.of("L1-02"));
        assertThat(output()).contains("[checklist] missing: L1-01").doesNotContain("[gate] ok");
    }

    @Test
    @DisplayName("a disabled test case carries no id")
    void disabledTestCaseCarriesNoId() throws IOException {
        report("TEST-fixture.Mixed.xml",
                "<testcase name=\"L1-01 first behaviour\" classname=\"fixture.Mixed\" time=\"0.0\">"
                        + "<skipped/></testcase>",
                LIVE_L1_02);

        assertThatThrownBy(() -> CoverageSummary.main(args)).isInstanceOf(IllegalStateException.class)
                .hasMessage("coverage gate failed: checklist ids without a test: L1-01");
        assertThat(idsFound()).isEqualTo(List.of("L1-02"));
        assertThat(output()).contains("[checklist] missing: L1-01").doesNotContain("[gate] ok");
    }

    @Test
    @DisplayName("a report older than the start of the build is not read")
    void staleReportIsNotRead() throws IOException {
        Path stale = report("TEST-fixture.Stale.xml", LIVE_L1_01);
        Files.setLastModifiedTime(stale, FileTime.from(Instant.parse("2020-01-01T00:00:00Z")));
        report("TEST-fixture.Fresh.xml", LIVE_L1_02);

        assertThatThrownBy(() -> CoverageSummary.main(args)).isInstanceOf(IllegalStateException.class)
                .hasMessage("coverage gate failed: checklist ids without a test: L1-01");
        assertThat(idsFound()).isEqualTo(List.of("L1-02"));
        assertThat(output()).contains("[checklist] stale report not read: mod/TEST-fixture.Stale.xml")
                .doesNotContain("TEST-fixture.Fresh.xml");
    }

    @Test
    @DisplayName("the summary files are written under the target directory beside the checklist")
    void summaryFilesLieBesideTheChecklist() throws IOException {
        report("TEST-fixture.Live.xml", LIVE_L1_01, LIVE_L1_02);

        CoverageSummary.main(args);

        Path target = root.resolve("gate").resolve("target");
        assertThat(target.resolve("coverage-summary.txt")).exists();
        assertThat(target.resolve("checklist-ids.txt")).exists();
        assertThat(root.resolve("bol-coverage")).doesNotExist();
    }

    private Path report(String fileName, String... testcaseElements) throws IOException {
        Path reports = root.resolve("mod").resolve("target").resolve("surefire-reports");
        Files.createDirectories(reports);
        String suite = fileName.substring("TEST-".length(), fileName.length() - ".xml".length());
        StringBuilder xml = new StringBuilder("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n")
                .append("<testsuite name=\"").append(suite).append("\" tests=\"").append(testcaseElements.length)
                .append("\" skipped=\"0\" failures=\"0\" errors=\"0\">\n");
        for (String testcase : testcaseElements) {
            xml.append("  ").append(testcase).append('\n');
        }
        xml.append("</testsuite>\n");
        return Files.writeString(reports.resolve(fileName), xml, StandardCharsets.UTF_8);
    }

    private String output() {
        return printed.toString(StandardCharsets.UTF_8);
    }

    private List<String> idsFound() throws IOException {
        return Files.readAllLines(root.resolve("gate").resolve("target").resolve("checklist-ids.txt"),
                StandardCharsets.UTF_8);
    }
}
