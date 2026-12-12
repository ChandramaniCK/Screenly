package com.screenly.user.service;

import com.screenly.user.entity.User;
import io.jsonwebtoken.Claims;

/**
 * Generates and verifies HMAC-SHA256 JWT tokens for Screenly users.
 */
public interface JwtService {

    String generateToken(User user);

    Claims parseClaims(String token);

    long getExpirationMs();
}
