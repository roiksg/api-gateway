package com.example.apigateway.filter;

import com.example.apigateway.filter.CustomRegistrationFilter.Config;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.gateway.filter.GatewayFilter;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.factory.AbstractGatewayFilterFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

@Component
public class CustomRegistrationFilter extends AbstractGatewayFilterFactory<Config> {

    private final WebClient webClient = WebClient.builder().build();
    private final ObjectMapper mapper = new ObjectMapper();

    @Value("${service.auth}")
    private String authServiceUrl;

    @Value("${service.user}")
    private String userServiceUrl;

    public CustomRegistrationFilter() {
        super(Config.class);
    }

    @Override
    public GatewayFilter apply(Config config) {
        return this::processRegistration;
    }

    private Mono<Void> processRegistration(ServerWebExchange exchange, GatewayFilterChain chain) {
        return exchange.getRequest().getBody()
            .reduce(new byte[]{}, (acc, dataBuffer) -> {
                byte[] newAcc = new byte[acc.length + dataBuffer.readableByteCount()];
                System.arraycopy(acc, 0, newAcc, 0, acc.length);
                dataBuffer.read(newAcc, acc.length, dataBuffer.readableByteCount());
                return newAcc;
            })
            .flatMap(bytes -> {
                String body = new String(bytes, StandardCharsets.UTF_8);

                Map<String, Object> requestMap;
                try {
                    requestMap = mapper.readValue(body, new TypeReference<>() {});
                } catch (Exception e) {
                    return badRequest(exchange, "Некорректный JSON");
                }

                //TODO ЗАМЕНТЬ эти поля на те, которые приходят в запросе регистрации
                String username = (String) requestMap.get("username");
                String password = (String) requestMap.get("password");
                String name = (String) requestMap.get("name");
                String email = (String) requestMap.get("email");

                if (username == null || password == null || name == null || email == null) {
                    return badRequest(exchange, "Обязательные поля отсутствуют");
                }

                // 1. Сначала сохраняем учётные данные в Authentication Service
                //TODO ЗАМЕНИТЬ путь /internal/register-credentials на реальный эндпоинт auth-сервиса
                return webClient.post()
                    .uri(authServiceUrl + "/internal/register-credentials")
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(Map.of(
                        "username", username,
                        "password", password
                    ))
                    .retrieve()
                    .bodyToMono(Map.class)
                    .flatMap(authResponse -> {
                        // Предполагаем, что auth-сервис возвращает { "userId": "12345" }
                        String userId = (String) authResponse.get("userId");
                        if (userId == null) {
                            return serverError(exchange, "Auth-сервис не вернул userId");
                        }

                        // 2. Сохраняем профиль пользователя в User Service
                        //TODO  ЗАМЕНИТЬ путь /internal/create-profile на свой
                        return webClient.post()
                            .uri(userServiceUrl + "/internal/create-profile")
                            .contentType(MediaType.APPLICATION_JSON)
                            .bodyValue(Map.of(
                                "userId", userId,
                                "name",   name,
                                "email",  email
                                // добавь любые другие поля
                            ))
                            .retrieve()
                            .toBodilessEntity()
                            .thenReturn(userId) // Успех
                            .onErrorResume(error -> {
                                // ROLLBACK — удаляем учётные данные, если профиль не сохранился
                                // ЗАМЕНИ путь на реальный эндпоинт отката
                                return webClient.delete()
                                    .uri(authServiceUrl + "/internal/rollback-credentials/" + userId)
                                    .retrieve()
                                    .toBodilessEntity()
                                    .then(Mono.error(new RuntimeException("Регистрация не удалась, выполнен откат")));
                            });
                    })
                    .flatMap(userId -> okResponse(exchange, Map.of(
                        "message", "Регистрация прошла успешно",
                        "userId", userId
                    )))
                    .onErrorResume(err -> serverError(exchange, err.getMessage()));
            });
    }

    private Mono<Void> badRequest(ServerWebExchange exchange, String msg) {
        return writeResponse(exchange, HttpStatus.BAD_REQUEST, msg);
    }

    private Mono<Void> serverError(ServerWebExchange exchange, String msg) {
        return writeResponse(exchange, HttpStatus.INTERNAL_SERVER_ERROR, msg);
    }

    private Mono<Void> okResponse(ServerWebExchange exchange, Object body) {
        try {
            byte[] bytes = mapper.writeValueAsBytes(body);
            exchange.getResponse().setStatusCode(HttpStatus.CREATED);
            exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_JSON);
            return exchange.getResponse()
                .writeWith(Mono.just(exchange.getResponse()
                    .bufferFactory().wrap(bytes)));
        } catch (Exception e) {
            return serverError(exchange, "Ошибка формирования ответа");
        }
    }

    private Mono<Void> writeResponse(ServerWebExchange exchange, HttpStatus status, String message) {
        exchange.getResponse().setStatusCode(status);
        exchange.getResponse().getHeaders().setContentType(MediaType.TEXT_PLAIN);
        return exchange.getResponse()
            .writeWith(Mono.just(exchange.getResponse()
                .bufferFactory().wrap(message.getBytes(StandardCharsets.UTF_8))));
    }

    public static class Config {
        // Конфигурация не нужна
    }
}