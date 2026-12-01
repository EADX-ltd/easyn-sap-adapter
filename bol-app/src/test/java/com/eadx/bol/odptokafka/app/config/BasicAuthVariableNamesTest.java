package com.eadx.bol.odptokafka.app.config;

import com.eadx.bol.odptokafka.common.security.basic.BasicAuthProperties;
import com.eadx.bol.odptokafka.common.security.basic.BasicWebSecurityConfigurerAdapter;
import com.eadx.bol.odptokafka.common.security.basic.CorsProperties;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.support.PropertiesLoaderUtils;
import org.springframework.security.crypto.factory.PasswordEncoderFactories;

import java.io.IOException;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The start-up error raised for a blank basic-auth credential names the environment variable that
 * {@code runtime.properties} binds the property to, so renaming a variable in either place fails here. The variable
 * is read from the raw {@code ${NAME:}} value of each {@code application.basic.auth.*} key in the file.
 */
class BasicAuthVariableNamesTest {

    private static final String PREFIX = "application.basic.auth.";
    private static final Pattern PLACEHOLDER = Pattern.compile("^\\$\\{([A-Z0-9_]+):.*\\}$");

    private static Properties properties;

    @BeforeAll
    static void loadRuntimeProperties() throws IOException {
        properties = PropertiesLoaderUtils.loadProperties(new ClassPathResource("runtime.properties"));
    }

    static Stream<Arguments> blankCredentials() {
        return Stream.of(
                Arguments.of("application.basic.auth.username",
                        new BasicAuthProperties(" ", "pw", new BasicAuthProperties.Read("reader", "rpw"))),
                Arguments.of("application.basic.auth.password",
                        new BasicAuthProperties("operator", " ", new BasicAuthProperties.Read("reader", "rpw"))),
                Arguments.of("application.basic.auth.read.username",
                        new BasicAuthProperties("operator", "pw", new BasicAuthProperties.Read(" ", "rpw"))),
                Arguments.of("application.basic.auth.read.password",
                        new BasicAuthProperties("operator", "pw", new BasicAuthProperties.Read("reader", " "))));
    }

    @ParameterizedTest(name = "the start-up error for blank {0} names the variable runtime.properties binds it to")
    @MethodSource("blankCredentials")
    void errorNamesTheBoundVariable(String key, BasicAuthProperties basicAuth) {
        String raw = properties.getProperty(key);
        assertThat(raw).as("runtime.properties value of %s", key).isNotNull();
        Matcher matcher = PLACEHOLDER.matcher(raw);
        assertThat(matcher.matches()).as("%s is bound as ${NAME:...}", key).isTrue();
        String variable = matcher.group(1);

        BasicWebSecurityConfigurerAdapter adapter =
                new BasicWebSecurityConfigurerAdapter(basicAuth, new CorsProperties(""));

        assertThatThrownBy(() -> adapter.userDetailsService(PasswordEncoderFactories.createDelegatingPasswordEncoder()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(key + " is blank: set the environment variable " + variable);
    }

    @Test
    @DisplayName("runtime.properties binds exactly the four basic-auth keys")
    void bindsExactlyTheFourKeys() {
        Set<String> keys = properties.stringPropertyNames().stream()
                .filter(name -> name.startsWith(PREFIX))
                .collect(Collectors.toSet());
        Set<String> table = blankCredentials()
                .map(arguments -> (String) arguments.get()[0])
                .collect(Collectors.toSet());

        assertThat(keys).isEqualTo(table);
    }
}
