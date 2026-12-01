<#--
  The third-party report of the bol-app jar: license-maven-plugin (goal add-third-party) renders it in every
  bol-app build into target/generated-sources/license/THIRD-PARTY-bol-app.txt, and the build ships it in the jar
  as BOOT-INF/classes/THIRD-PARTY-bol-app.txt.
  Format: '#' header lines; one line per runtime library,
  <groupId>:<artifactId>:<version>[:<classifier>]<TAB><licence>[ | <licence>...], licence names as the POMs (or
  src/license/override-THIRD-PARTY.properties) give them; last, one image:<path><TAB><licence> line per file that
  bol-app/Dockerfile adds to the image beside the jar.
  tools/licences/check-app-libraries.sh <jar> compares the library lines with the jar's BOOT-INF/lib.
  Context: dependencyMap, a collection of Map.Entry; key = the dependency's MavenProject, value = its licence names.
-->
# Third-party libraries in the bol-app jar (BOOT-INF/lib) and files the bol-app image adds beside it.
# Generated at build by license-maven-plugin (add-third-party); checked by tools/licences/check-app-libraries.sh.
# Format: <groupId>:<artifactId>:<version>[:<classifier>]<TAB><licence>[ | <licence>...]; image:<path><TAB><licence>
<#assign layertoolsDone = false/>
<#list dependencyMap as e>
<#assign p = e.getKey()/>
<#assign classifier = (p.artifact.classifier)!""/>
${p.groupId}:${p.artifactId}:${p.version}<#if classifier?has_content>:${classifier}</#if>${"\t"}${e.getValue()?join(" | ")}
<#-- spring-boot-maven-plugin adds spring-boot-jarmode-layertools to BOOT-INF/lib itself (includeLayerTools,
     default true), not through a dependency. Its line follows the first org.springframework.boot row, whichever
     Boot artifact that is, and takes that row's version (every Boot artifact carries the Boot version); the
     licence is the one its jar's META-INF/LICENSE.txt states (Apache License, Version 2.0). -->
<#if !layertoolsDone && p.groupId == "org.springframework.boot">
org.springframework.boot:spring-boot-jarmode-layertools:${p.version}${"\t"}Apache License, Version 2.0
<#assign layertoolsDone = true/>
</#if>
</#list>
image:/usr/lib/libsapjco3.so${"\t"}SAP proprietary licence (native library of SAP JCo, licensed by SAP to SAP customers; supplied by the operator from SAP)
