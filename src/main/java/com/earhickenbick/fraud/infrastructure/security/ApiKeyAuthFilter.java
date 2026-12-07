package com.earhickenbick.fraud.infrastructure.security;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Set;

@Component
public class ApiKeyAuthFilter extends OncePerRequestFilter {

    public static final String HEADER_NAME = "X-API-Key";
    private static final Set<String> MUTATING_METHODS = Set.of("POST", "PUT", "PATCH", "DELETE");

    private final byte[] expectedKeyBytes;

    public ApiKeyAuthFilter(@Value("${fraud.security.api-key:dev-fraud-api-key-change-me}") String apiKey) {
        this.expectedKeyBytes = apiKey.getBytes(StandardCharsets.UTF_8);
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain
    ) throws ServletException, IOException {
        String path = request.getRequestURI();
        String method = request.getMethod();

        if (path != null && path.startsWith("/api/") && MUTATING_METHODS.contains(method)) {
            String provided = request.getHeader(HEADER_NAME);
            if (provided == null || !MessageDigest.isEqual(
                    expectedKeyBytes, provided.getBytes(StandardCharsets.UTF_8))) {
                response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
                response.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
                response.getWriter().write(
                        "{\"title\":\"Unauthorized\",\"status\":401,\"detail\":\"Missing or invalid X-API-Key header\"}");
                return;
            }
        }

        filterChain.doFilter(request, response);
    }
}
