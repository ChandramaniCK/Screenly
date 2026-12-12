package com.screenly.user.service;

import com.screenly.user.dto.request.LoginRequest;
import com.screenly.user.dto.request.RegisterRequest;
import com.screenly.user.dto.response.AuthResponse;

/**
 * Handles user registration and credential authentication.
 */
public interface AuthService {

    AuthResponse register(RegisterRequest request);

    AuthResponse login(LoginRequest request);
}
