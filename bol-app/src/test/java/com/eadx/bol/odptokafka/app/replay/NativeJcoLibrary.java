package com.eadx.bol.odptokafka.app.replay;

import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * The pre-check of the Replay: SAP's native JCo library must sit in the directory the build names
 * ({@code sapjco.native.dir}, passed by surefire beside {@code java.library.path}) before any JCo class loads. Without
 * it JCo fails deep inside its static set-up; this check fails first, with one message naming the library file for the
 * platform, the JCo version and the directory. The file is looked up once per test JVM.
 */
public final class NativeJcoLibrary implements BeforeAllCallback {

    private static String failure;
    private static boolean checked;

    @Override
    public void beforeAll(ExtensionContext context) {
        check();
    }

    /** Throws with the one message when the library is missing; called before the first JCo class loads. */
    static synchronized void check() {
        if (!checked) {
            failure = missingLibraryMessage();
            checked = true;
        }
        if (failure != null) {
            throw new IllegalStateException(failure);
        }
    }

    private static String missingLibraryMessage() {
        String file = System.mapLibraryName("sapjco3");
        String dir = System.getProperty("sapjco.native.dir");
        String searched = dir != null ? dir : System.getProperty("java.library.path", "");
        for (String entry : searched.split(File.pathSeparator)) {
            if (!entry.isBlank()) {
                Path candidate = Paths.get(entry, file);
                if (Files.isRegularFile(candidate)) {
                    return null;
                }
            }
        }
        return "SAP JCo native library " + file + " (JCo " + System.getProperty("sapjco.version", "unknown")
                + ") not found in " + searched + ". Put SAP's library for this platform there, or point "
                + "-Dsapjco.native.dir at the directory that holds it.";
    }
}
