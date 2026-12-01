# Third-party notices

This repository contains third-party code and binaries, and the jar and the images it builds redistribute third-party libraries. Their notices follow.

## Runtime jar and image

- Library list: `THIRD-PARTY-bol-app.txt` names every third-party library in `BOOT-INF/lib` of the `bol-app` jar, one line per library: `<groupId>:<artifactId>:<version>`, a TAB, its licence as the library's POM states it. A last `image:` line names the native library that the `bol-app` image adds.
- Where it lies: every `bol-app` build generates it (`license-maven-plugin`, goal `add-third-party`, template `bol-app/src/license/third-party.ftl`) into `bol-app/target/generated-sources/license/` and ships it inside the jar as `BOOT-INF/classes/THIRD-PARTY-bol-app.txt`; the image carries it inside the jar. It is not committed. A library whose POM declares no licence fails the build until `bol-app/src/license/override-THIRD-PARTY.properties` gives it one, with its source.
- Check: `tools/licences/check-app-libraries.sh bol-app/target/bol-app-1.0.1.jar` reads the list out of the jar and fails when a jar in `BOOT-INF/lib` (other than the `bol-*` modules) has no line, a line has no jar, a licence is unknown or empty, or SAP JCo or its native library is missing.

Two items in that jar and image come from SAP:

- SAP JCo, `com.sap.conn.jco:com.sap.conn.jco.sapjco3:3.1.7`, bundled in `BOOT-INF/lib` of the `bol-app` jar. Licence: SAP proprietary; SAP licenses JCo to SAP customers, and the operator supplies it from SAP (README "SAP JCo"). Its POM declares no licence, so the list takes it from `override-THIRD-PARTY.properties`.
- `libsapjco3.so`, the native library of SAP JCo, which `bol-app/Dockerfile` copies from `bol-app/odp/` to `/usr/lib/libsapjco3.so` in the image. Licence: SAP proprietary, as SAP JCo; the operator takes it from SAP's JCo archive.
