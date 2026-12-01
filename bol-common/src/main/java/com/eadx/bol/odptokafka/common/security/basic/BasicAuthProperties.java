package com.eadx.bol.odptokafka.common.security.basic;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * The two HTTP Basic credentials of {@link BasicWebSecurityConfigurerAdapter}, under the prefix
 * {@code application.basic.auth}. {@link #toString()} prints {@code ***} in place of each password.
 *
 * @param username the operator user name
 * @param password the operator password
 * @param read     the read credential, under {@code application.basic.auth.read}
 */
@ConfigurationProperties("application.basic.auth")
public record BasicAuthProperties(String username, String password, @DefaultValue Read read) {

    /**
     * Shows the user names and hides the passwords.
     *
     * @return the components, each password as {@code ***}
     */
    @Override
    public String toString() {
        return "BasicAuthProperties[username=" + username + ", password=***, read=" + read + "]";
    }

    /**
     * The read credential, under the prefix {@code application.basic.auth.read}. {@link #toString()} prints
     * {@code ***} in place of the password.
     *
     * @param username the read user name
     * @param password the read password
     */
    public record Read(String username, String password) {

        /**
         * Shows the user name and hides the password.
         *
         * @return the components, the password as {@code ***}
         */
        @Override
        public String toString() {
            return "Read[username=" + username + ", password=***]";
        }
    }
}
