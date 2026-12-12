package com.screenly.user.service;

import com.screenly.common.dto.PageResponse;
import com.screenly.user.dto.request.UpdateProfileRequest;
import com.screenly.user.dto.response.UserProfileResponse;

import java.util.UUID;

/**
 * Manages authenticated user profiles and admin user queries.
 */
public interface UserService {

    UserProfileResponse getProfile(UUID userId);

    UserProfileResponse updateProfile(UUID userId, UpdateProfileRequest request);

    PageResponse<UserProfileResponse> listUsers(int page, int size);
}
