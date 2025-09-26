package com.pragma.validation;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import com.amazonaws.services.lambda.runtime.events.SQSEvent;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.ObjectMapper; // Jackson
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.Map;

public class App implements RequestHandler<SQSEvent, Void> {

    private final WebClient webClient;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final String requestServiceUrl = System.getenv("REQUEST_SERVICE_URL");
    private final String requestServiceApiKey = System.getenv("REQUEST_SERVICE_API_KEY");

    public App() {
        this.webClient = WebClient.builder().build();
    }

    @Override
    public Void handleRequest(SQSEvent sqsEvent, Context context) {
        for (SQSEvent.SQSMessage msg : sqsEvent.getRecords()) {
            try {

                String messageBody = msg.getBody();
                context.getLogger().log("LOG 1: Mensaje crudo de SQS: " + messageBody);

                LoanIdMessage message = objectMapper.readValue(messageBody, LoanIdMessage.class);
                long loanId = message.loanId;
                context.getLogger().log("LOG 2: ID del préstamo parseado: " + loanId);


                getLoanDetails(loanId, context)
                        .flatMap(loanDetails -> {

                            context.getLogger().log("LOG 4: Objeto LoanDetails deserializado: " + loanDetails.toString());

                            double maxDebtCapacity = loanDetails.userBaseSalary * 0.35;
                            double existingDebt = loanDetails.totalMonthlyDebt;
                            double availableCapacity = maxDebtCapacity - existingDebt;
                            double newLoanPayment = calculateMonthlyPayment(loanDetails.amount, loanDetails.interestRate, loanDetails.termMonths);

                            context.getLogger().log(String.format(
                                    "LOG 5: Cálculo para Préstamo %d: Capacidad Máxima=%.2f, Deuda Existente=%.2f, Capacidad Disponible=%.2f, Nueva Cuota=%.2f",
                                    loanId, maxDebtCapacity, existingDebt, availableCapacity, newLoanPayment
                            ));

                            String decision;
                            if (newLoanPayment > availableCapacity) {
                                decision = "REJECTED";
                            } else if (loanDetails.amount > (loanDetails.userBaseSalary * 5)) {
                                decision = "MANUAL_REVIEW";
                            } else {
                                decision = "APPROVED";
                            }

                            context.getLogger().log(String.format("LOG 6: Decisión final para préstamo %d: %s", loanId, decision));
                            return updateLoanStatus(loanId, decision);

                        }).block();

            } catch (Exception e) {
                context.getLogger().log("Error fatal procesando validación para mensaje " + msg.getMessageId() + ": " + e.getMessage());
                throw new RuntimeException(e);
            }
        }
        return null;
    }

    private Mono<LoanDetails> getLoanDetails(long loanId, Context context) {
        String url = requestServiceUrl + "/api/v1/internal/solicitudes/" + loanId + "/details";
        return webClient.get()
                .uri(url)
                .header("X-API-KEY", requestServiceApiKey)
                .retrieve()
                .bodyToMono(String.class)
                .flatMap(jsonBody -> {

                    context.getLogger().log("LOG 3: Respuesta JSON cruda del servicio: " + jsonBody);
                    try {

                        LoanDetails details = objectMapper.readValue(jsonBody, LoanDetails.class);
                        return Mono.just(details);
                    } catch (Exception e) {
                        context.getLogger().log("¡FALLO LA DESERIALIZACIÓN!: " + e.getMessage());
                        return Mono.error(e);
                    }
                })
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(2))
                        .filter(throwable -> throwable instanceof WebClientResponseException)
                        .doBeforeRetry(retrySignal ->
                                context.getLogger().log("Error en la llamada o préstamo no encontrado, reintentando... Intento #" + (retrySignal.totalRetries() + 1))
                        )
                        .onRetryExhaustedThrow((retryBackoffSpec, retrySignal) ->
                                retrySignal.failure()
                        )
                );
    }

    private Mono<Void> updateLoanStatus(long loanId, String decision) {
        String url = requestServiceUrl + "/api/v1/internal/solicitudes/" + loanId + "/decision";
        return webClient.put()
                .uri(url)
                .header("X-API-KEY", requestServiceApiKey)
                .bodyValue(Map.of("decision", decision))
                .retrieve()
                .bodyToMono(Void.class);
    }

    private double calculateMonthlyPayment(long amount, double interestRate, int termMonths) {
        if (interestRate == 0) return (double) amount / termMonths;
        double monthlyInterestRate = (interestRate / 100) / 12;
        double numerator = monthlyInterestRate * Math.pow(1 + monthlyInterestRate, termMonths);
        double denominator = Math.pow(1 + monthlyInterestRate, termMonths) - 1;
        if (denominator == 0) return Double.POSITIVE_INFINITY;
        return amount * (numerator / denominator);
    }



    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class LoanIdMessage {
        public long loanId;
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class LoanDetails {
        public long amount;
        public int termMonths;
        public double interestRate;
        public long userBaseSalary;
        public long totalMonthlyDebt;

        @Override
        public String toString() {
            return "LoanDetails{" + "amount=" + amount + ", termMonths=" + termMonths + ", interestRate=" + interestRate + ", userBaseSalary=" + userBaseSalary + ", totalMonthlyDebt=" + totalMonthlyDebt + '}';
        }
    }
}