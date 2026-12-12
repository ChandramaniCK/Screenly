package com.screenly.user.controller;

import com.screenly.common.dto.ApiResponse;
import com.screenly.common.dto.PageResponse;
import com.screenly.common.security.SecurityHeaders;
import com.screenly.user.dto.request.UpdateProfileRequest;
import com.screenly.user.dto.response.UserProfileResponse;
import com.screenly.user.service.UserService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

/**
 * Authenticated profile management and ADMIN user directory endpoints.
 */
@RestController
@RequestMapping("/api/users")
@RequiredArgsConstructor
public class UserController {

    private final UserService userService;

    @GetMapping("/me")
    public ResponseEntity<ApiResponse<UserProfileResponse>> getCurrentProfile(
            Authentication authentication,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        UUID userId = UUID.fromString(authentication.getName());
        return ResponseEntity.ok(ApiResponse.ok(
                userService.getProfile(userId),
                "Profile fetched successfully",
                correlationId
        ));
    }

    @PutMapping("/me")
    public ResponseEntity<ApiResponse<UserProfileResponse>> updateCurrentProfile(
            Authentication authentication,
            @Valid @RequestBody UpdateProfileRequest request,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        UUID userId = UUID.fromString(authentication.getName());
        Error starting ApplicationContext. To display the condition evaluation report re-run your application with 'debug' enabled.
        2026-12-12T06:27:54.171+05:30 ERROR 21304 --- [api-gateway] [           main] o.s.b.d.LoggingFailureAnalysisReporter   :

***************************
        APPLICATION FAILED TO START
***************************

        Description:

        Web server failed to start. Port 8080 was already in use.

        Action:

        Identify and stop the process that's listening on port 8080 or configure this application to listen on another port.


        Process finished with exit code 1
        return ResponseEntity.ok(ApiResponse.ok(
                userService.updateProfile(userId, request),
                "Profile updated successfully",
                correlationId
        ));
    }

    @GetMapping
    @PreAuthorize("hasRole('ADMIN')")
    public ResponseEntity<ApiResponse<PageResponse<UserProfileResponse>>> listUsers(
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        return ResponseEntity.ok(ApiResponse.ok(
                userService.listUsers(page, size),
                "Users fetched successfully",
                correlationId
        ));
    }

    @GetMapping("/{id}")
    @PreAuthorize("hasRole('ADMIN')")
    public ResponseEntity<ApiResponse<UserProfileResponse>> getUserById(
            @PathVariable UUID id,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        return ResponseEntity.ok(ApiResponse.ok(
                userService.getProfile(id),
                "User fetched successfully",
                correlationId
        ));
    }
}
