package org.example.auth;

import org.example.TestServices;
import org.example.model.Role;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

// AuthService register / activate / login contract tests.
class AuthServiceTest {

    private TestServices services;

    @BeforeEach
    void setUp() {
        services = new TestServices();
    }

    @Test
    void registerActivateLoginHappyPath() {
        AuthService.RegisterResult reg =
                services.authService.register("alice", 85.0, Role.APPLICANT);

        assertNotNull(reg.applicantId());
        assertNotNull(reg.activationToken());

        services.authService.activate("alice", reg.activationToken(), "P@ssw0rd!");

        AuthService.LoginResult login =
                services.authService.login("alice", "P@ssw0rd!");

        assertEquals(reg.applicantId(), login.applicantId());
        assertEquals(Role.APPLICANT, login.role());
    }

    @Test
    void duplicateUsernameThrows() {
        services.authService.register("bob", 80.0, Role.APPLICANT);
        assertThrows(DuplicateUsernameException.class,
                () -> services.authService.register("bob", 75.0, Role.APPLICANT));
    }

    @Test
    void loginBeforeActivationRejected() {
        services.authService.register("carol", 90.0, Role.APPLICANT);
        assertThrows(IllegalArgumentException.class,
                () -> services.authService.login("carol", "somepass"));
    }

    @Test
    void secondActivationRejected() {
        AuthService.RegisterResult reg =
                services.authService.register("dave", 70.0, Role.APPLICANT);
        services.authService.activate("dave", reg.activationToken(), "FirstPass1!");
        assertThrows(IllegalStateException.class,
                () -> services.authService.activate("dave", reg.activationToken(), "SecondPass1!"));
    }

    @Test
    void loginWithWrongPasswordThrows() {
        AuthService.RegisterResult reg =
                services.authService.register("eve", 75.0, Role.APPLICANT);
        services.authService.activate("eve", reg.activationToken(), "CorrectPass1!");
        assertThrows(IllegalArgumentException.class,
                () -> services.authService.login("eve", "WrongPass!"));
    }

    @Test
    void loginWithUnknownUsernameThrows() {
        assertThrows(IllegalArgumentException.class,
                () -> services.authService.login("nobody", "pass"));
    }

    @Test
    void activationWithWrongTokenThrows() {
        services.authService.register("frank", 60.0, Role.APPLICANT);
        assertThrows(IllegalArgumentException.class,
                () -> services.authService.activate("frank", "wrong-token", "Pass1!"));
    }
}