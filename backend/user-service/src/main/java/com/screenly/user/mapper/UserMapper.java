package com.screenly.user.mapper;

import com.screenly.user.dto.response.UserProfileResponse;
import com.screenly.user.entity.User;
import org.springframework.stereotype.Component;

/**
 * Maps User JPA entities to safe API response DTOs.
 */
@Component
public class UserMapper {

    public UserProfileResponse toProfileResponse(User user) {
        return new UserProfileResponse(
                user.getId(),
                user.getFullName(),
                user.getEmail(),
                user.getPhone(),
                user.getRole(),
                user.getPreferredCity(),
                user.isActive(),
                user.getCreatedAt(),
                user.getUpdatedAt()
        );
    }
}
