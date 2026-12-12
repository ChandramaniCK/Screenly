package com.screenly.user.service.impl;

import com.screenly.common.dto.PageResponse;
import com.screenly.common.exception.ResourceNotFoundException;
import com.screenly.user.dto.request.UpdateProfileRequest;
import com.screenly.user.dto.response.UserProfileResponse;
import com.screenly.user.entity.User;
import com.screenly.user.entity.UserRole;
import com.screenly.user.mapper.UserMapper;
import com.screenly.user.repository.UserRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.Pageable;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class UserServiceImplTest {

    @Mock
    private UserRepository userRepository;

    @Spy
    private UserMapper userMapper = new UserMapper();

    @InjectMocks
    private UserServiceImpl userService;

    @Test
    void getProfileShouldReturnMappedProfileWhenUserExists() {
        UUID userId = UUID.randomUUID();
        User user = sampleUser(userId);
        when(userRepository.findById(userId)).thenReturn(Optional.of(user));

        UserProfileResponse response = userService.getProfile(userId);

        assertThat(response.id()).isEqualTo(userId);
        assertThat(response.email()).isEqualTo("maya@screenly.dev");
        assertThat(response.role()).isEqualTo(UserRole.USER);
    }

    @Test
    void getProfileShouldThrowResourceNotFoundWhenMissing() {
        UUID userId = UUID.randomUUID();
        when(userRepository.findById(userId)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> userService.getProfile(userId))
                .isInstanceOf(ResourceNotFoundException.class);
    }

    @Test
    void updateProfileShouldPersistTrimmedFields() {
        UUID userId = UUID.randomUUID();
        User user = sampleUser(userId);
        when(userRepository.findById(userId)).thenReturn(Optional.of(user));
        when(userRepository.save(any(User.class))).thenAnswer(inv -> inv.getArgument(0));

        UpdateProfileRequest request = new UpdateProfileRequest("  Maya Kapoor  ", " +919988776655 ", "  Pune ");
        UserProfileResponse response = userService.updateProfile(userId, request);

        assertThat(response.fullName()).isEqualTo("Maya Kapoor");
        assertThat(response.phone()).isEqualTo("+919988776655");
        assertThat(response.preferredCity()).isEqualTo("Pune");
    }

    @Test
    void listUsersShouldReturnPaginatedProfiles() {
        UUID userId = UUID.randomUUID();
        when(userRepository.findAll(any(Pageable.class)))
                .thenReturn(new PageImpl<>(List.of(sampleUser(userId))));

        PageResponse<UserProfileResponse> page = userService.listUsers(0, 10);

        assertThat(page.content()).hasSize(1);
        assertThat(page.totalElements()).isEqualTo(1);
        assertThat(page.last()).isTrue();
    }

    private User sampleUser(UUID id) {
        return User.builder()
                .id(id)
                .fullName("Maya Rao")
                .email("maya@screenly.dev")
                .passwordHash("$2a$10$hash")
                .phone("+919876543210")
                .role(UserRole.USER)
                .preferredCity("Mumbai")
                .active(true)
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build();
    }
}
