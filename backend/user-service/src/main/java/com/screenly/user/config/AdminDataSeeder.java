package com.screenly.user.config;

import com.screenly.user.entity.User;
import com.screenly.user.entity.UserRole;
import com.screenly.user.repository.UserRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Component;

/**
 * Seeds a default ADMIN account in development environments when enabled and missing.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class AdminDataSeeder implements ApplicationRunner {

    private final AdminProperties adminProperties;
    private final UserRepository userRepository;
    private final PasswordEncoder passwordEncoder;

    @Override
    public void run(ApplicationArguments args) {
        if (!adminProperties.seedEnabled()) {
            return;
        }
        String normalizedEmail = adminProperties.email().trim().toLowerCase();
        if (userRepository.existsByEmailIgnoreCase(normalizedEmail)) {
            return;
        }

        User admin = User.builder()
                .fullName(adminProperties.fullName())
                .email(normalizedEmail)
                .passwordHash(passwordEncoder.encode(adminProperties.password()))
                .role(UserRole.ADMIN)
                .build();
        userRepository.save(admin);
        log.info("Seeded default ADMIN user: {}", normalizedEmail);
    }
}
