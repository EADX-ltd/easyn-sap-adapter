package com.eadx.bol.odptokafka.coverage;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;

import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;
import org.xml.sax.SAXException;

/**
 * Last step of the reactor and the gate of the build: prints the line and branch coverage per module from the
 * aggregate JaCoCo CSV and the checklist ids found in the display names of the surefire reports, then fails when a
 * module's line coverage is under the minimum or when an id of the checklist file has no test. Branch coverage is
 * printed, not enforced.
 *
 * <p>Arguments: the aggregate {@code jacoco.csv}, the reactor root directory, the checklist file, the minimum line
 * coverage in percent, then {@code <module dir>=<artifactId>} pairs in print order. Runs inside Maven through
 * {@code exec:java}, so it never calls {@code System.exit}: a failed gate is an exception from {@code main}, which
 * {@code exec:java} turns into a build failure carrying its message.
 *
 * <p>The checklist file holds one id per line, {@code #} starts a comment. A line {@code <id> opt-in <dir>} names a
 * test that runs only in an opt-in profile: its id is found when a {@code .java} file under {@code <dir>} (relative to
 * the reactor root) contains {@code @DisplayName("<id>}.
 *
 * <p>Only tests that ran in this build carry ids: a test case with a {@code <skipped>} child ({@code @Disabled}, a
 * failed assumption) carries none, and a report last modified before the start of the build (a test class removed
 * since, a module left out with {@code -pl}) is not read and is named on a
 * {@code [checklist] stale report not read:} line. The start of the build is the start of this JVM, which is Maven's
 * own because the class runs through {@code exec:java}.
 */
public final class CoverageSummary {

    private static final Pattern CHECKLIST_ID = Pattern.compile("\\bL[1-7]-[0-9]{2}\\b");
    private static final String OPT_IN = "opt-in";

    private CoverageSummary() {
    }

    /**
     * Runs the gate: prints the coverage per module into {@code target/coverage-summary.txt} and the checklist ids
     * found into {@code target/checklist-ids.txt} beside the checklist file (the directory created when missing), then
     * fails when a module's line coverage is under the minimum or a checklist id has no test.
     *
     * @param args the aggregate {@code jacoco.csv}, the reactor root, the checklist file, the minimum line coverage in
     *             percent, then {@code <module dir>=<artifactId>} pairs in print order
     * @throws IllegalArgumentException when fewer than four arguments are given, a module argument is not
     *                                  {@code <dir>=<artifactId>}, or the minimum is not a number
     * @throws IllegalStateException    when the gate fails; the message lists every failure, each also printed on a
     *                                  {@code [gate] FAIL} line
     * @throws IOException              when a report or the checklist cannot be read or an output file cannot be written
     */
    public static void main(String[] args) throws IOException {
        if (args.length < 4) {
            throw new IllegalArgumentException(
                    "usage: <jacoco.csv> <reactor root> <checklist file> <min line %> <dir=artifactId>...");
        }
        Path csv = Path.of(args[0]);
        Path root = Path.of(args[1]);
        Path checklist = Path.of(args[2]);
        Threshold min = Threshold.parse(args[3]);
        Map<String, String> modules = new LinkedHashMap<>();
        for (String pair : Arrays.asList(args).subList(4, args.length)) {
            int eq = pair.indexOf('=');
            if (eq <= 0) {
                throw new IllegalArgumentException("module argument is not <dir>=<artifactId>: " + pair);
            }
            modules.put(pair.substring(0, eq), pair.substring(eq + 1));
        }
        Path out = checklist.toAbsolutePath().resolveSibling("target");
        Files.createDirectories(out);

        List<String> failures = new ArrayList<>();
        printCoverage(csv, modules, min, out.resolve("coverage-summary.txt"), failures);
        TreeSet<String> found = printChecklistIds(root, modules.keySet(), out.resolve("checklist-ids.txt"));
        printMissingIds(root, checklist, found, failures);

        if (!failures.isEmpty()) {
            failures.forEach(failure -> System.out.println("[gate] FAIL " + failure));
            throw new IllegalStateException("coverage gate failed: " + String.join("; ", failures));
        }
        System.out.println("[gate] ok");
    }

    /**
     * The minimum line coverage in percent: the parsed value the gate compares against and the argument text the
     * report lines print.
     *
     * @param value the minimum as a number
     * @param text the minimum as given on the command line
     */
    private record Threshold(double value, String text) {

        static Threshold parse(String text) {
            return new Threshold(Double.parseDouble(text), text);
        }
    }

    private static void printCoverage(Path csv, Map<String, String> modules, Threshold min, Path summary,
            List<String> failures) throws IOException {
        List<String> rows = Files.isRegularFile(csv) ? Files.readAllLines(csv, StandardCharsets.UTF_8) : List.of();
        if (rows.isEmpty()) {
            System.out.println("[coverage] no aggregate report (no execution data)");
            failures.add("no aggregate report: run the tests of all modules");
            return;
        }
        List<String> header = Arrays.asList(rows.get(0).split(",", -1));
        int group = column(header, "GROUP");
        int lineMissed = column(header, "LINE_MISSED");
        int lineCovered = column(header, "LINE_COVERED");
        int branchMissed = column(header, "BRANCH_MISSED");
        int branchCovered = column(header, "BRANCH_COVERED");

        // per artifactId: covered lines, total lines, covered branches, total branches
        Map<String, long[]> sumsByArtifact = new LinkedHashMap<>();
        for (String row : rows.subList(1, rows.size())) {
            if (row.isBlank()) {
                continue;
            }
            String[] cells = row.split(",", -1);
            String groupName = cells[group];
            String artifactId = groupName.substring(groupName.lastIndexOf('/') + 1);
            long[] sums = sumsByArtifact.computeIfAbsent(artifactId, k -> new long[4]);
            sums[0] += Long.parseLong(cells[lineCovered]);
            sums[1] += Long.parseLong(cells[lineMissed]) + Long.parseLong(cells[lineCovered]);
            sums[2] += Long.parseLong(cells[branchCovered]);
            sums[3] += Long.parseLong(cells[branchMissed]) + Long.parseLong(cells[branchCovered]);
        }

        List<String> printed = new ArrayList<>();
        for (Map.Entry<String, String> module : modules.entrySet()) {
            long[] sums = sumsByArtifact.getOrDefault(module.getValue(), new long[4]);
            String name = module.getKey() + " (" + module.getValue() + ")";
            if (sums[1] == 0) {
                printed.add(String.format(Locale.ROOT, "[coverage] %s lines 0/0 NO FIGURE", name));
                failures.add(name + " has no figure (no counted line in the aggregate report)");
                continue;
            }
            double linePct = 100.0 * sums[0] / sums[1];
            double branchPct = sums[3] == 0 ? 0.0 : 100.0 * sums[2] / sums[3];
            boolean under = linePct < min.value();
            printed.add(String.format(Locale.ROOT, "[coverage] %s lines %d/%d = %.1f%% branches %d/%d = %.1f%% %s",
                    name, sums[0], sums[1], linePct, sums[2], sums[3], branchPct,
                    under ? "UNDER " + min.text() + "%" : "ok"));
            if (under) {
                failures.add(String.format(Locale.ROOT, "%s %.1f%% < %s%%", name, linePct, min.text()));
            }
        }
        printed.forEach(System.out::println);
        Files.write(summary, printed, StandardCharsets.UTF_8);
    }

    private static TreeSet<String> printChecklistIds(Path root, Iterable<String> dirs, Path idFile)
            throws IOException {
        TreeSet<String> ids = new TreeSet<>();
        Instant buildStart = ProcessHandle.current().info().startInstant().orElseThrow(() ->
                new IllegalStateException("the start of the build is unknown: cannot tell stale surefire reports"));
        for (String dir : dirs) {
            Path reports = root.resolve(dir).resolve("target").resolve("surefire-reports");
            if (!Files.isDirectory(reports)) {
                continue;
            }
            try (DirectoryStream<Path> files = Files.newDirectoryStream(reports, "TEST-*.xml")) {
                for (Path file : files) {
                    if (Files.getLastModifiedTime(file).toInstant().isBefore(buildStart)) {
                        System.out.println("[checklist] stale report not read: " + dir + "/" + file.getFileName());
                        continue;
                    }
                    NodeList testcases = parse(file).getElementsByTagName("testcase");
                    for (int i = 0; i < testcases.getLength(); i++) {
                        Element testcase = (Element) testcases.item(i);
                        if (hasChild(testcase, "skipped")) {
                            continue;
                        }
                        Matcher id = CHECKLIST_ID.matcher(testcase.getAttribute("name"));
                        while (id.find()) {
                            ids.add(id.group());
                        }
                    }
                }
            }
        }
        System.out.println("[checklist] ids: " + String.join(" ", ids));
        Files.write(idFile, ids, StandardCharsets.UTF_8);
        return ids;
    }

    private static Document parse(Path file) throws IOException {
        try {
            DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
            factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            DocumentBuilder builder = factory.newDocumentBuilder();
            return builder.parse(file.toFile());
        } catch (ParserConfigurationException | SAXException e) {
            throw new IllegalStateException("surefire report is not readable XML: " + file, e);
        }
    }

    private static boolean hasChild(Element element, String name) {
        for (Node child = element.getFirstChild(); child != null; child = child.getNextSibling()) {
            if (child.getNodeType() == Node.ELEMENT_NODE && name.equals(child.getNodeName())) {
                return true;
            }
        }
        return false;
    }

    private static void printMissingIds(Path root, Path checklist, TreeSet<String> found, List<String> failures)
            throws IOException {
        if (!Files.isRegularFile(checklist)) {
            System.out.println("[checklist] no checklist file " + checklist);
            failures.add("no checklist file " + checklist);
            return;
        }
        List<String> missing = new ArrayList<>();
        for (String raw : Files.readAllLines(checklist, StandardCharsets.UTF_8)) {
            String line = raw.strip();
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }
            String[] parts = line.split("\\s+");
            String id = parts[0];
            boolean present;
            if (parts.length == 3 && OPT_IN.equals(parts[1])) {
                present = sourceCarries(root.resolve(parts[2]), id);
            } else if (parts.length == 1) {
                present = found.contains(id);
            } else {
                throw new IllegalStateException("checklist line is not <id> or <id> opt-in <dir>: " + line);
            }
            if (!present) {
                missing.add(id);
            }
        }
        System.out.println("[checklist] missing: " + (missing.isEmpty() ? "none" : String.join(" ", missing)));
        if (!missing.isEmpty()) {
            failures.add("checklist ids without a test: " + String.join(" ", missing));
        }
    }

    private static boolean sourceCarries(Path dir, String id) throws IOException {
        if (!Files.isDirectory(dir)) {
            return false;
        }
        String marker = "@DisplayName(\"" + id;
        try (Stream<Path> files = Files.walk(dir)) {
            for (Path file : (Iterable<Path>) files.filter(p -> p.toString().endsWith(".java"))::iterator) {
                if (Files.readString(file, StandardCharsets.UTF_8).contains(marker)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static int column(List<String> header, String name) {
        int index = header.indexOf(name);
        if (index < 0) {
            throw new IllegalStateException("column " + name + " missing in the coverage CSV header");
        }
        return index;
    }
}
