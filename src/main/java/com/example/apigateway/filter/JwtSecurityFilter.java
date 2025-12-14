package com.example.apigateway.filter;

import java.util.List;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

@Component
public class JwtSecurityFilter implements GlobalFilter, Ordered {

    private final WebClient webClient = WebClient.builder().build();

    @Value("${service.auth}")
    private String authServiceUrl;  // Базовый URL auth-service

    @Value("${auth.validateEndpoint}")
    private String validateEndpoint;  // Путь к эндпоинту валидации, напр. /validate-token

    @Override
    public int getOrder() {
        return -100; // Выполняется рано
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        String path = exchange.getRequest().getPath().toString();

        // Пропускаем публичные эндпоинты (login, register)
        if (path.equals("/login") || path.equals("/register")) {
            return chain.filter(exchange);
        }

        // Извлекаем токен
        List<String> authHeaders = exchange.getRequest().getHeaders().get("Authorization");
        if (authHeaders == null || authHeaders.isEmpty() || !authHeaders.get(0).startsWith("Bearer ")) {
            return unauthorized(exchange);
        }

        String token = authHeaders.get(0).substring(7);

        // Подготавливаем данные для отправки в auth-service
        Map<String, String> validationRequest = Map.of(
            "token", token,
            "path", path,                  // Передаём путь для проверки ролей/доступа
            "method", exchange.getRequest().getMethod().name()  // GET, POST etc.
        );

        // Вызываем auth-service для валидации
        return webClient.post()
            .uri(authServiceUrl + validateEndpoint)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(validationRequest)
            .retrieve()
            .toBodilessEntity()
            .flatMap(response -> {
                HttpStatus status = HttpStatus.valueOf(response.getStatusCode().value());
                if (status.is2xxSuccessful()) {
                    // Валидно и доступ разрешён — продолжаем
                    return chain.filter(exchange);
                } else if (status == HttpStatus.FORBIDDEN) {
                    return forbidden(exchange);
                } else {
                    return unauthorized(exchange);
                }
            })
            .onErrorResume(throwable -> {
                // Ошибка связи или auth-service down — 503 или 401
                return serviceUnavailable(exchange);
            });
    }

    private Mono<Void> unauthorized(ServerWebExchange exchange) {
        exchange.getResponse().setStatusCode(HttpStatus.UNAUTHORIZED);
        return exchange.getResponse().setComplete();
    }

    private Mono<Void> forbidden(ServerWebExchange exchange) {
        exchange.getResponse().setStatusCode(HttpStatus.FORBIDDEN);
        return exchange.getResponse().setComplete();
    }

    private Mono<Void> serviceUnavailable(ServerWebExchange exchange) {
        exchange.getResponse().setStatusCode(HttpStatus.SERVICE_UNAVAILABLE);
        return exchange.getResponse().setComplete();
    }

}
