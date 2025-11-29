package com.example.demo;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.BinaryMessage;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.handler.AbstractWebSocketHandler;
import software.amazon.awssdk.services.transcribestreaming.TranscribeStreamingAsyncClient;
import software.amazon.awssdk.services.transcribestreaming.model.*;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.transcribestreaming.model.AudioEvent;
import software.amazon.awssdk.services.transcribestreaming.model.AudioStream;
import software.amazon.awssdk.services.transcribestreaming.model.StartStreamTranscriptionResponseHandler;
import software.amazon.awssdk.services.translate.TranslateClient;
import software.amazon.awssdk.services.translate.model.TranslateTextRequest;
import software.amazon.awssdk.services.translate.model.TranslateTextResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import org.reactivestreams.Publisher;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
import software.amazon.awssdk.core.async.SdkPublisher;

@SpringBootApplication
public class DemoApplication {

	public static void main(String[] args) {
		SpringApplication.run(DemoApplication.class, args);
	}

	@Bean
	public TranscribeStreamingAsyncClient transcribeStreamingAsyncClient(
			@Value("${aws.region:us-east-2}") String regionName) {
		return TranscribeStreamingAsyncClient.builder()
				.region(Region.of(regionName))
				.build();
	}

	@Bean
	public TranslateClient translateClient(
			@Value("${aws.region:us-east-2}") String regionName) {
		return TranslateClient.builder()
				.region(Region.of(regionName))
				.build();
	}
}

@Configuration
@EnableWebSocket
class WebSocketConfig implements WebSocketConfigurer {

	private final AudioTranscribeStreamHandler transcribeHandler;

	public WebSocketConfig(AudioTranscribeStreamHandler transcribeHandler) {
		this.transcribeHandler = transcribeHandler;
	}

	@Override
	public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
		registry.addHandler(transcribeHandler, "/ws/transcribe/**").setAllowedOrigins("*");
	}
}

@org.springframework.stereotype.Component
class AudioTranscribeStreamHandler extends AbstractWebSocketHandler {

	private static final Logger logger = LoggerFactory.getLogger(AudioTranscribeStreamHandler.class);
	private final TranscribeStreamingAsyncClient transcribeClient;
	private final TranslateClient translateClient;

	public AudioTranscribeStreamHandler(TranscribeStreamingAsyncClient transcribeClient, TranslateClient translateClient) {
		this.transcribeClient = transcribeClient;
		this.translateClient = translateClient;
	}

	@Override
	public void afterConnectionEstablished(WebSocketSession session) throws Exception {
		logger.info("WebSocket connection established: {}", session.getId());
		
		// Extract languages from request path (e.g., /ws/transcribe/en/ru or /ws/transcribe/ru/en)
		String path = session.getUri().getPath();
		logger.debug("WebSocket path: {}", path);
		
		String sourceLanguage = "en";
		String targetLanguage = "ru";
		
		// Path format: /ws/transcribe/sourceLanguage/targetLanguage
		if (path != null) {
			String[] parts = path.split("/");
			// parts[0] = "", parts[1] = "ws", parts[2] = "transcribe", parts[3] = source, parts[4] = target
			if (parts.length > 3) {
				sourceLanguage = parts[3];
			}
			if (parts.length > 4) {
				targetLanguage = parts[4];
			}
		}
		
		session.getAttributes().put("sourceLanguage", sourceLanguage);
		session.getAttributes().put("targetLanguage", targetLanguage);
		
		logger.info("Languages set - Source: {}, Target: {}", sourceLanguage, targetLanguage);
		session.sendMessage(new TextMessage("{\"status\": \"connected\", \"message\": \"Ready to transcribe\"}"));
	}

	@Override
	public void handleBinaryMessage(WebSocketSession session, BinaryMessage message) throws Exception {
		ByteBuffer payload = message.getPayload();
		byte[] audioBytes = new byte[payload.remaining()];
		payload.get(audioBytes);

		logger.debug("Received audio chunk: {} bytes", audioBytes.length);

		Map<String, Object> sessionData = session.getAttributes();
		
		// Initialize transcription on first chunk
		if (!sessionData.containsKey("transcriptionStarted")) {
			sessionData.put("transcriptionStarted", true);
			sessionData.put("chunkCount", 0);
			sessionData.put("audioQueue", new LinkedBlockingQueue<byte[]>());
			logger.info("Starting transcription for session: {}", session.getId());
			startTranscription(session);
		}
		
		// Queue audio for transcription
		BlockingQueue<byte[]> queue = (BlockingQueue<byte[]>) sessionData.get("audioQueue");
		if (queue != null) {
			queue.offer(audioBytes);
		}
		
		int chunkCount = (Integer) sessionData.get("chunkCount") + 1;
		sessionData.put("chunkCount", chunkCount);
		
		if (chunkCount % 10 == 0) {
			logger.info("Session {}: {} chunks received (~{} KB)", 
				session.getId(), chunkCount, (chunkCount * audioBytes.length) / 1024);
		}
	}

	@Override
	public void handleTextMessage(WebSocketSession session, TextMessage message) throws Exception {
		String payload = message.getPayload();
		logger.info("Received text message: {}", payload);
		
		if ("end".equalsIgnoreCase(payload)) {
			int totalChunks = (Integer) session.getAttributes().getOrDefault("chunkCount", 0);
			BlockingQueue<byte[]> queue = (BlockingQueue<byte[]>) session.getAttributes().get("audioQueue");
			
			if (queue != null) {
				queue.offer(new byte[0]); // Signal end
			}
			
			logger.info("Transcription ended for session: {}. Total chunks: {}", session.getId(), totalChunks);
			session.sendMessage(new TextMessage("{\"status\": \"completed\", \"message\": \"Transcription finished\"}"));
			
			// Close after a delay to allow final processing
			new Thread(() -> {
				try {
					Thread.sleep(2000);
					session.close();
				} catch (Exception e) {
					logger.error("Error closing session", e);
				}
			}).start();
		}
	}

	@Override
	public void handleTransportError(WebSocketSession session, Throwable exception) throws Exception {
		logger.error("Transport error on session {}: {}", session.getId(), exception.getMessage());
		try {
			session.sendMessage(new TextMessage("{\"error\": \"" + exception.getMessage() + "\"}"));
		} catch (Exception e) {
			logger.error("Error sending error message", e);
		}
	}

	private void startTranscription(WebSocketSession session) {
		BlockingQueue<byte[]> audioQueue = (BlockingQueue<byte[]>) session.getAttributes().get("audioQueue");
		String sourceLanguage = (String) session.getAttributes().getOrDefault("sourceLanguage", "en");
		String targetLanguage = (String) session.getAttributes().getOrDefault("targetLanguage", "ru");
		
		new Thread(() -> {
			try {
				logger.info("AWS Transcribe Streaming started for session: {} with languages: {} -> {}", session.getId(), sourceLanguage, targetLanguage);
				
				// Map language code to AWS language code
				String awsLanguageCode = getAwsLanguageCode(sourceLanguage);
				
				// Create AWS request
				StartStreamTranscriptionRequest request = StartStreamTranscriptionRequest.builder()
						.languageCode(awsLanguageCode)
						.mediaEncoding(MediaEncoding.PCM)
						.mediaSampleRateHertz(48000)
						.build();
				
				// Create audio publisher
				AudioPublisher audioPublisher = new AudioPublisher(audioQueue);
				
				// Create response handler
				TranscriptionResponseHandler responseHandler = new TranscriptionResponseHandler(session, translateClient, sourceLanguage, targetLanguage);
				
				// Call AWS Transcribe Streaming
				transcribeClient.startStreamTranscription(request, audioPublisher, responseHandler)
						.whenComplete((response, error) -> {
							if (error != null) {
								logger.error("Transcription failed: {}", error.getMessage());
								try {
									session.sendMessage(new TextMessage("{\"error\": \"" + error.getMessage() + "\"}"));
								} catch (Exception e) {
									logger.error("Error sending error", e);
								}
							} else {
								logger.info("Transcription completed successfully");
							}
						})
						.join();
				
				logger.info("Transcription stream closed for session: {}", session.getId());
				
			} catch (Exception e) {
				logger.error("Error in transcriber thread: {}", e.getMessage(), e);
				try {
					session.sendMessage(new TextMessage("{\"error\": \"" + e.getMessage() + "\"}"));
				} catch (Exception ex) {
					logger.error("Error sending error", ex);
				}
			}
		}, "transcriber-" + session.getId()).start();
	}

	private String escapeJson(String str) {
		if (str == null) return "";
		return str.replace("\"", "\\\"").replace("\n", "\\n").replace("\r", "\\r");
	}

	private String getAwsLanguageCode(String languageCode) {
		switch (languageCode.toLowerCase()) {
			case "en": return "en-US";
			case "es": return "es-ES";
			case "fr": return "fr-FR";
			case "de": return "de-DE";
			case "it": return "it-IT";
			case "pt": return "pt-BR";
			case "ru": return "ru-RU";
			case "zh": return "zh-CN";
			case "ja": return "ja-JP";
			case "ko": return "ko-KR";
			case "ar": return "ar-AE";
			case "hi": return "hi-IN";
			default: return "en-US";
		}
	}
}

class AudioPublisher implements Publisher<AudioStream> {
	private final BlockingQueue<byte[]> audioQueue;
	private static final Logger logger = LoggerFactory.getLogger(AudioPublisher.class);

	public AudioPublisher(BlockingQueue<byte[]> audioQueue) {
		this.audioQueue = audioQueue;
	}

	@Override
	public void subscribe(Subscriber<? super AudioStream> s) {
		s.onSubscribe(new AudioSubscription(s, audioQueue));
	}

	private static class AudioSubscription implements Subscription {
		private final Subscriber<? super AudioStream> subscriber;
		private final BlockingQueue<byte[]> audioQueue;
		private final ExecutorService executor = Executors.newFixedThreadPool(1);
		private final AtomicLong demand = new AtomicLong(0);
		private static final Logger logger = LoggerFactory.getLogger(AudioSubscription.class);

		AudioSubscription(Subscriber<? super AudioStream> subscriber, BlockingQueue<byte[]> audioQueue) {
			this.subscriber = subscriber;
			this.audioQueue = audioQueue;
		}

		@Override
		public void request(long n) {
			if (n <= 0) {
				subscriber.onError(new IllegalArgumentException("Demand must be positive"));
				return;
			}

			demand.getAndAdd(n);

			executor.submit(() -> {
				try {
					do {
						byte[] audioData = audioQueue.take();
						
						// Empty byte array signals end of stream
						if (audioData.length == 0) {
							logger.info("End of audio stream reached");
							subscriber.onComplete();
							break;
						}
						
						AudioEvent audioEvent = AudioEvent.builder()
								.audioChunk(SdkBytes.fromByteArray(audioData))
								.build();
						
						subscriber.onNext(audioEvent);
					} while (demand.decrementAndGet() > 0);
				} catch (InterruptedException e) {
					logger.error("AudioPublisher interrupted", e);
					subscriber.onError(e);
				} catch (Exception e) {
					logger.error("Error in audio publisher", e);
					subscriber.onError(e);
				}
			});
		}

		@Override
		public void cancel() {
			executor.shutdown();
		}
	}
}

class TranscriptionResponseHandler implements StartStreamTranscriptionResponseHandler {
	private final WebSocketSession session;
	private final TranslateClient translateClient;
	private final String sourceLanguage;
	private final String targetLanguage;
	private static final Logger logger = LoggerFactory.getLogger(TranscriptionResponseHandler.class);

	public TranscriptionResponseHandler(WebSocketSession session, TranslateClient translateClient, String sourceLanguage, String targetLanguage) {
		this.session = session;
		this.translateClient = translateClient;
		this.sourceLanguage = sourceLanguage;
		this.targetLanguage = targetLanguage;
	}

	@Override
	public void responseReceived(StartStreamTranscriptionResponse response) {
		logger.info("Transcription response received: {}", response.requestId());
	}

	@Override
	public void onEventStream(SdkPublisher<TranscriptResultStream> publisher) {
		logger.info("Event stream received, subscribing to publisher");
		
		publisher.subscribe(new Subscriber<TranscriptResultStream>() {
			@Override
			public void onSubscribe(Subscription s) {
				logger.info("Subscription established, requesting Long.MAX_VALUE items");
				s.request(Long.MAX_VALUE);
				logger.info("Demand requested successfully");
			}

			@Override
			public void onNext(TranscriptResultStream event) {
				logger.info("onNext called with event type: {}", event.getClass().getSimpleName());
				
				if (event instanceof TranscriptEvent) {
					logger.info("Received TranscriptEvent");
					TranscriptEvent transcriptEvent = (TranscriptEvent) event;
					Transcript transcript = transcriptEvent.transcript();
					logger.info("Transcript has {} results", transcript.results().size());
					
					for (int i = 0; i < transcript.results().size(); i++) {
						Result result = transcript.results().get(i);
						logger.info("Result {}: isPartial={}, alternatives={}", i, result.isPartial(), result.alternatives().size());
						
						if (!result.isPartial()) {
							logger.info("Processing final result {}", i);
							for (int j = 0; j < result.alternatives().size(); j++) {
								Alternative alternative = result.alternatives().get(j);
								String transcriptText = alternative.transcript();
								logger.info("Alternative {}: {}", j, transcriptText);
								
								double confidence = alternative.items().stream()
										.mapToDouble(item -> item.confidence() != null ? item.confidence() : 1.0)
										.average()
										.orElse(1.0);
								
								logger.info("Confidence: {}, Session open: {}", confidence, session.isOpen());
								
								try {
									if (session.isOpen()) {
										// Translate to target language
										TranslateTextRequest translateRequest = TranslateTextRequest.builder()
												.text(transcriptText)
												.sourceLanguageCode(sourceLanguage)
												.targetLanguageCode(targetLanguage)
												.build();
										
										String translatedText = translateClient.translateText(translateRequest).translatedText();
										logger.info("Translated ({}->{}): {} -> {}", sourceLanguage, targetLanguage, transcriptText, translatedText);
										
										String jsonResponse = "{\"transcript\": \"" + escapeJson(transcriptText) + "\", \"translation\": \"" + escapeJson(translatedText) + "\", \"confidence\": " + confidence + "}";
										session.sendMessage(new TextMessage(jsonResponse));
										logger.info("Sent transcript with translation");
									} else {
										logger.warn("Session not open, cannot send transcript");
									}
								} catch (Exception e) {
									logger.error("Error sending transcript", e);
								}
							}
						} else {
							logger.debug("Skipping partial result {}", i);
						}
					}
				} else {
					logger.info("Event is not TranscriptEvent, it is: {}", event.getClass().getName());
				}
			}

			@Override
			public void onError(Throwable t) {
				logger.error("ERROR in event stream subscriber", t);
			}

			@Override
			public void onComplete() {
				logger.info("Event stream subscriber onComplete called");
			}
		});
	}

	@Override
	public void exceptionOccurred(Throwable throwable) {
		logger.error("Exception occurred: {}", throwable.getMessage(), throwable);
		try {
			if (session.isOpen()) {
				session.sendMessage(new TextMessage("{\"error\": \"" + escapeJson(throwable.getMessage()) + "\"}"));
			}
		} catch (Exception e) {
			logger.error("Error sending error message", e);
		}
	}

	@Override
	public void complete() {
		logger.info("Transcription completed");
		try {
			if (session.isOpen()) {
				session.sendMessage(new TextMessage("{\"status\": \"completed\"}"));
			} else {
				logger.info("Session already closed, skipping completion message");
			}
		} catch (Exception e) {
			logger.error("Error sending completion message", e);
		}
	}

	private String escapeJson(String str) {
		if (str == null) return "";
		return str.replace("\"", "\\\"").replace("\n", "\\n").replace("\r", "\\r");
	}
}
