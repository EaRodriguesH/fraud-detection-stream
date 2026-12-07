package com.earhickenbick.fraud.infrastructure.security;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Set;

@Component
public class ApiKeyAuthInterceptor implements HandlerInterceptor {

    public static final String HEADER_NAME = "X-API-Key";
    private static final Set<String> MUTATING_METHODS = Set.of("POST", "PUT", "PATCH", "DELETE");

    private final byte[] expectedKeyBytes;

    public ApiKeyAuthInterceptor(@Value("${fraud.security.api-key:dev-fraud-api-key-change-me}") String apiKey) {
        this.expectedKeyBytes = apiKey.getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) throws Exception {
        if (MUTATING_METHODS.contains(request.getMethod())) {
            String provided = request.getHeader(HEADER_NAME);
            if (provided == null || !MessageDigest.isEqual(
                    expectedKeyBytes, provided.getBytes(StandardCharsets.UTF_8))) {
                response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
                response.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
                response.getWriter().write(
                        "{\"title\":\"Unauthorized\",\"status\":401,\"detail\":\"Missing or invalid X-API-Key header\"}");
                return false;
            }
        }
        return true;
    }
}
