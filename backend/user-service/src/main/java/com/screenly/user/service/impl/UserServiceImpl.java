package com.screenly.user.service.impl;

import com.screenly.common.dto.PageResponse;
import com.screenly.common.exception.ResourceNotFoundException;
import com.screenly.user.dto.request.UpdateProfileRequest;
import com.screenly.user.dto.response.UserProfileResponse;
import com.screenly.user.entity.User;
import com.screenly.user.mapper.UserMapper;
import com.screenly.user.repository.UserRepository;
import com.screenly.user.service.UserService;
import lombok.RequiredArgsConstructor;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

/**
 * Profile management and administrative user lookup service.
 */
@Service
@RequiredArgsConstructor
public class UserServiceImpl implements UserService {

    private final UserRepository userRepository;
    private final UserMapper userMapper;

    @Override
    @Transactional(readOnly = true)
    public UserProfileResponse getProfile(UUID userId) {
        User user = findUserOrThrow(userId);
        return userMapper.toProfileResponse(user);
    }

    @Override
    @Transactional
    public UserProfileResponse updateProfile(UUID userId, UpdateProfileRequest request) {
        User user = findUserOrThrow(userId);
        user.setFullName(request.fullName().trim());
        user.setPhone(normalizeOptional(request.phone()));
        user.setPreferredCity(normalizeOptional(request.preferredCity()));

        User updated = userRepository.save(user);
        return userMapper.toProfileResponse(updated);
    }

    @Override
    @Transactional(readOnly = true)
    public PageResponse<UserProfileResponse> listUsers(int page, int size) {
        int safePage = Math.max(page, 0);
        int safeSize = Math.min(Math.max(size, 1), 100);
        Page<UserProfileResponse> result = userRepository
                .findAll(PageRequest.of(safePage, safeSize, Sort.by(Sort.Direction.DESC, "createdAt")))
                .map(userMapper::toProfileResponse);

        return new PageResponse<>(
                result.getContent(),
                result.getNumber(),
                result.getSize(),
                result.getTotalElements(),
                result.getTotalPages(),
                result.isLast()
        );
    }

    private User findUserOrThrow(UUID userId) {
        return userRepository.findById(userId)
                .orElseThrow(() -> new ResourceNotFoundException("User not found with id: " + userId));
    }

    private String normalizeOptional(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        return value.trim();
    }
}
