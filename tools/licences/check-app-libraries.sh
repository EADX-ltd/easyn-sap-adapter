#!/bin/zsh
# The app licence check: the bol-app jar carries its third-party report, and the report covers every library
# the jar bundles, each with a known licence.
#   (a) the report BOOT-INF/classes/THIRD-PARTY-bol-app.txt is in the jar (written by license-maven-plugin,
#       goal add-third-party, in every bol-app build)
#   (b) the jar's BOOT-INF/lib names, minus the bol-* module jars, equal the report's libraries mapped to
#       <artifactId>-<version>[-<classifier>].jar, in both directions
#   (c) no library line of the report has an empty licence or one that says "unknown"
#   (d) the report names SAP JCo (com.sap.conn.jco.sapjco3) and the native library of the image (libsapjco3)
# Report lines: '#' lines are the header; a library line is <groupId>:<artifactId>:<version>[:<classifier>]<TAB><licence>;
# the line image:<path><TAB><licence> names a file the image adds beside the jar.
# Makes no Maven call: run it on a packaged jar (cd bol && ./mvnw package -pl bol-app).
# usage: check-app-libraries.sh <jar>
#   <jar>: the bol-app jar, e.g. bol-app/target/bol-app-1.0.1.jar
# Needs zsh: stops on the first unchecked error.
setopt err_exit no_unset pipe_fail
[[ $# -eq 1 && -f ${1-} ]] || { print -u2 "usage: check-app-libraries.sh <jar>"; exit 64 }
JAR=${1:A}
REPORT_NAME=THIRD-PARTY-bol-app.txt
TMP=$(mktemp -d)
trap 'rm -rf $TMP' EXIT

if ! unzip -p $JAR BOOT-INF/classes/$REPORT_NAME > $TMP/report 2>/dev/null || [[ ! -s $TMP/report ]]; then
  print "FAIL report $REPORT_NAME not in ${JAR:t}"
  exit 1
fi

# The libraries Spring Boot's repackage put into the jar, without the bol-* module jars
{ unzip -Z1 $JAR 'BOOT-INF/lib/*.jar' 2>/dev/null || true } \
  | sed 's|.*/||' | grep -vE '^bol-(common|adapter)-' | LC_ALL=C sort > $TMP/jar-libs || true

# The report's library lines: column 1 has 3 or 4 ':'-separated fields and is no image: line
awk -F'\t' '!/^#/ && $1 !~ /^image:/ { n = split($1, a, ":"); if (n == 3 || n == 4) print }' $TMP/report > $TMP/lib-lines
awk -F'\t' '{ n = split($1, a, ":"); print a[2] "-" a[3] (n == 4 ? "-" a[4] : "") ".jar" }' $TMP/lib-lines \
  | LC_ALL=C sort > $TMP/report-libs

jars=$(wc -l < $TMP/jar-libs | tr -d ' ')
entries=$(wc -l < $TMP/report-libs | tr -d ' ')

print "jar-minus-report:"
LC_ALL=C comm -23 $TMP/jar-libs $TMP/report-libs | tee $TMP/jar-minus
print "report-minus-jar:"
LC_ALL=C comm -13 $TMP/jar-libs $TMP/report-libs | tee $TMP/report-minus

unknown=$(awk -F'\t' '{ print $2 }' $TMP/lib-lines | grep -ciE 'unknown|^$' || true)
print "unknown-or-empty-licences: $unknown"
if [[ $unknown != 0 ]]; then
  awk -F'\t' 'tolower($2) ~ /unknown/ || $2 == "" { print "  " $1 }' $TMP/lib-lines
fi

jco=0 native=0
grep -q 'com\.sap\.conn\.jco\.sapjco3' $TMP/report && jco=1
grep -q 'libsapjco3' $TMP/report && native=1
print "jco: $jco native: $native"

problems=()
[[ -s $TMP/jar-minus ]] && problems+=("$(wc -l < $TMP/jar-minus | tr -d ' ') jar libraries not in the report")
[[ -s $TMP/report-minus ]] && problems+=("$(wc -l < $TMP/report-minus | tr -d ' ') report entries not in the jar")
[[ $unknown != 0 ]] && problems+=("$unknown unknown or empty licences")
(( jco )) || problems+=("com.sap.conn.jco.sapjco3 missing")
(( native )) || problems+=("libsapjco3 missing")
if (( ${#problems} )); then
  print "FAIL app libraries: ${(j:, :)problems}"
  exit 1
fi
print "PASS app libraries: $jars jars, $entries report entries"
