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
import software.amazon.awssdk.services.polly.PollyClient;
import software.amazon.awssdk.services.polly.model.SynthesizeSpeechRequest;
import software.amazon.awssdk.services.polly.model.SynthesizeSpeechResponse;
import software.amazon.awssdk.services.polly.model.OutputFormat;
import software.amazon.awssdk.services.polly.model.VoiceId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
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

	@Bean
	public PollyClient pollyClient(
			@Value("${aws.region:us-east-2}") String regionName) {
		return PollyClient.builder()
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
		// Register handler for all language combinations
		String[] languages = {"en", "es", "fr", "de", "it", "pt", "ru", "zh", "ja", "ko", "ar", "hi"};
		for (String source : languages) {
			for (String target : languages) {
				registry.addHandler(transcribeHandler, "/ws/transcribe/" + source + "/" + target).setAllowedOrigins("*");
			}
		}
	}
}

@org.springframework.stereotype.Component
class AudioTranscribeStreamHandler extends AbstractWebSocketHandler {

	private static final Logger logger = LoggerFactory.getLogger(AudioTranscribeStreamHandler.class);
	private final TranscribeStreamingAsyncClient transcribeClient;
	private final TranslateClient translateClient;
	private final PollyClient pollyClient;

	public AudioTranscribeStreamHandler(TranscribeStreamingAsyncClient transcribeClient, TranslateClient translateClient, PollyClient pollyClient) {
		this.transcribeClient = transcribeClient;
		this.translateClient = translateClient;
		this.pollyClient = pollyClient;
	}
	
	private void directTranslateAndSend(WebSocketSession session, String transcriptText, double confidence, boolean shouldSynthesize) {
		try {
			if (session.isOpen() && !transcriptText.isEmpty()) {
				String sourceLanguage = (String) session.getAttributes().getOrDefault("sourceLanguage", "en");
				String targetLanguage = (String) session.getAttributes().getOrDefault("targetLanguage", "ru");
				
				// Check if this synthesis should be skipped
				boolean skipSynthesis = (boolean) session.getAttributes().getOrDefault("skipNextSynthesis", false);
				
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
				
				// Synthesize audio from translated text only if requested and not skipped
				if (shouldSynthesize && !skipSynthesis) {
					directSynthesizeSpeech(session, targetLanguage, translatedText);
				}
				
				// Reset skip synthesis flag after processing
				if (skipSynthesis) {
					session.getAttributes().put("skipNextSynthesis", false);
					logger.info("Skip synthesis flag reset for session: {}", session.getId());
				}
			} else if (!session.isOpen()) {
				logger.warn("Session not open, cannot send transcript");
			}
		} catch (Exception e) {
			logger.error("Error sending transcript", e);
		}
	}
	
	private void directSynthesizeSpeech(WebSocketSession session, String targetLanguage, String translatedText) {
		// Run in separate thread to avoid blocking
		new Thread(() -> {
			try {
				String voiceId = getPollyVoiceId(targetLanguage);
				logger.info("Starting Polly synthesis with voice: {} for text: {}", voiceId, translatedText);
				
				SynthesizeSpeechRequest synthesizeRequest = SynthesizeSpeechRequest.builder()
						.text(translatedText)
						.outputFormat(OutputFormat.MP3)
						.voiceId(VoiceId.fromValue(voiceId))
						.build();
				
				logger.info("Calling Polly synthesizeSpeech...");
				byte[] audioBytes = pollyClient.synthesizeSpeech(synthesizeRequest).readAllBytes();
				
				logger.info("Synthesized audio: {} bytes", audioBytes.length);
				
				// Send audio as binary message
				if (session.isOpen()) {
					logger.info("Session is open, sending binary message with {} bytes", audioBytes.length);
					BinaryMessage binaryMessage = new BinaryMessage(audioBytes);
					session.sendMessage(binaryMessage);
					logger.info("Sent synthesized audio to client");
				} else {
					logger.warn("Session is not open, cannot send audio");
				}
			} catch (Exception e) {
				logger.error("Error synthesizing speech", e);
			}
		}).start();
	}
	
	private String getPollyVoiceId(String languageCode) {
		switch (languageCode.toLowerCase()) {
			case "en": return "Joanna";
			case "es": return "Lucia";
			case "fr": return "Celine";
			case "de": return "Hans";
			case "it": return "Giorgio";
			case "pt": return "Vitoria";
			case "ru": return "Maxim";
			case "zh": return "Zhiyu";
			case "ja": return "Mizuki";
			case "ko": return "Seoyeon";
			case "ar": return "Zeina";
			case "hi": return "Aditi";
			default: return "Joanna";
		}
	}

	@Override
	public void afterConnectionEstablished(WebSocketSession session) throws Exception {
		logger.info("WebSocket connection established: {}", session.getId());
		
		// Extract languages from request path (e.g., /ws/transcribe/en/ru)
		String path = session.getUri().getPath();
		logger.info("WebSocket path: {}", path);
		
		String sourceLanguage = "en";
		String targetLanguage = "ru";
		
		// Path format: /ws/transcribe/sourceLanguage/targetLanguage
		// Example: /ws/transcribe/en/es
		if (path != null && path.startsWith("/ws/transcribe/")) {
			String pathSegment = path.substring("/ws/transcribe/".length());
			String[] parts = pathSegment.split("/");
			if (parts.length > 0) {
				sourceLanguage = parts[0];
			}
			if (parts.length > 1) {
				targetLanguage = parts[1];
			}
		}
		
		session.getAttributes().put("sourceLanguage", sourceLanguage);
		session.getAttributes().put("targetLanguage", targetLanguage);
		
		logger.info("WebSocket connected - Source: {}, Target: {} (session: {})", sourceLanguage, targetLanguage, session.getId());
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
			logger.info("Starting transcription for session: {} with source language: {}", session.getId(), 
				sessionData.get("sourceLanguage"));
			startTranscription(session);
		}
		
		// Queue audio for transcription
		BlockingQueue<byte[]> queue = (BlockingQueue<byte[]>) sessionData.get("audioQueue");
		if (queue != null) {
			boolean offered = queue.offer(audioBytes);
			logger.debug("Audio chunk queued (size: {}, offered: {})", audioBytes.length, offered);
		} else {
			logger.warn("Audio queue is null for session: {}", session.getId());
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
		} else if (payload.startsWith("skipSynthesis:")) {
			boolean skip = Boolean.parseBoolean(payload.substring("skipSynthesis:".length()));
			session.getAttributes().put("skipNextSynthesis", skip);
			logger.info("Skip next synthesis: {} for session: {}", skip, session.getId());
		} else if (payload.startsWith("translate:")) {
			String textToTranslate = payload.substring("translate:".length()).trim();
			if (!textToTranslate.isEmpty()) {
				logger.info("Direct text translation request for session: {}: {}", session.getId(), textToTranslate);
				directTranslateAndSend(session, textToTranslate, 1.0, true);
			} else {
				logger.warn("Empty text received for translation in session: {}", session.getId());
			}
		}
	}

	@Override
	public void handleTransportError(WebSocketSession session, Throwable exception) throws Exception {
		logger.debug("Transport error on session {}: {}", session.getId(), exception.getMessage());
		try {
			if (session.isOpen()) {
				session.sendMessage(new TextMessage("{\"error\": \"" + exception.getMessage() + "\"}"));
			}
		} catch (Exception e) {
			logger.debug("Error sending error message (session may be closed)", e);
		}
	}

	private void startTranscription(WebSocketSession session) {
		BlockingQueue<byte[]> audioQueue = (BlockingQueue<byte[]>) session.getAttributes().get("audioQueue");
		String sourceLanguage = (String) session.getAttributes().getOrDefault("sourceLanguage", "en");
		String targetLanguage = (String) session.getAttributes().getOrDefault("targetLanguage", "ru");
		
		new Thread(() -> {
			try {
				logger.info("AWS Transcribe Streaming started for session: {} with languages: {} -> {}", session.getId(), sourceLanguage, targetLanguage);
				
				// Small delay to allow audio to start queuing
				Thread.sleep(50);
				
				// Map language code to AWS language code
				String awsLanguageCode = getAwsLanguageCode(sourceLanguage);
				logger.debug("AWS Language Code: {}", awsLanguageCode);
				
				// Create AWS request
				StartStreamTranscriptionRequest request = StartStreamTranscriptionRequest.builder()
						.languageCode(awsLanguageCode)
						.mediaEncoding(MediaEncoding.PCM)
						.mediaSampleRateHertz(48000)
						.build();
				
				// Create audio publisher
				AudioPublisher audioPublisher = new AudioPublisher(audioQueue);
				logger.debug("AudioPublisher created");
				
				// Create response handler
				TranscriptionResponseHandler responseHandler = new TranscriptionResponseHandler(session, translateClient, pollyClient, sourceLanguage, targetLanguage);
				logger.debug("ResponseHandler created");
				
				// Call AWS Transcribe Streaming
				logger.info("Starting AWS Transcribe stream");
				transcribeClient.startStreamTranscription(request, audioPublisher, responseHandler)
						.whenComplete((response, error) -> {
							if (error != null) {
								logger.error("Transcription failed: {}", error.getMessage(), error);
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
	private final PollyClient pollyClient;
	private final String sourceLanguage;
	private final String targetLanguage;
	private static final Logger logger = LoggerFactory.getLogger(TranscriptionResponseHandler.class);
	private StringBuilder textBuffer = new StringBuilder();
	private volatile long lastResultTimestamp = System.currentTimeMillis();
	private ScheduledExecutorService pauseDetector;
	private static final long PAUSE_THRESHOLD_MS = 1500; // 1.5 seconds of silence

	public TranscriptionResponseHandler(WebSocketSession session, TranslateClient translateClient, PollyClient pollyClient, String sourceLanguage, String targetLanguage) {
		this.session = session;
		this.translateClient = translateClient;
		this.pollyClient = pollyClient;
		this.sourceLanguage = sourceLanguage;
		this.targetLanguage = targetLanguage;
		logger.info("TranscriptionResponseHandler initialized");
		
		// Start pause detector
		pauseDetector = Executors.newScheduledThreadPool(1);
		pauseDetector.scheduleAtFixedRate(this::checkForPause, PAUSE_THRESHOLD_MS, 500, TimeUnit.MILLISECONDS);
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
						logger.debug("Result {}: isPartial={}, alternatives={}", i, result.isPartial(), result.alternatives().size());
						
						for (int j = 0; j < result.alternatives().size(); j++) {
							Alternative alternative = result.alternatives().get(j);
							String transcriptText = alternative.transcript();
							
							if (!transcriptText.isEmpty() && !result.isPartial()) {
								// Update timestamp for pause detection
								lastResultTimestamp = System.currentTimeMillis();
								
								// Buffer final results and check for sentence boundaries
								synchronized(textBuffer) {
									if (textBuffer.length() > 0) {
										textBuffer.append(" ");
									}
									textBuffer.append(transcriptText);
									logger.debug("Added final result to buffer: {}", transcriptText);
									
									// Check if we have complete sentences
									processSentences();
								}
							}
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
		
		// Shutdown pause detector
		shutdownPauseDetector();
		
		// Process any remaining text in buffer
		synchronized(textBuffer) {
			if (textBuffer.length() > 0) {
				String remainingText = textBuffer.toString();
				textBuffer.setLength(0);
				logger.info("Processing remaining buffered text: {}", remainingText);
				translateAndSend(remainingText, 1.0, true);
			}
		}
		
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

	private void processSentences() {
		// Extract and process complete sentences from textBuffer
		String text = textBuffer.toString();
		int lastSentenceEnd = -1;
		
		// Find the last sentence-ending punctuation
		for (int i = text.length() - 1; i >= 0; i--) {
			char c = text.charAt(i);
			if (c == '.' || c == '!' || c == '?') {
				lastSentenceEnd = i + 1;
				break;
			}
		}
		
		// If we found a sentence ending, process all complete sentences up to that point
		if (lastSentenceEnd > 0) {
			String completeSentences = text.substring(0, lastSentenceEnd).trim();
			String remainingText = text.substring(lastSentenceEnd).trim();
			
			logger.info("Found complete sentence(s): {}", completeSentences);
			
			// Clear buffer and re-add remaining text
			textBuffer.setLength(0);
			if (!remainingText.isEmpty()) {
				textBuffer.append(remainingText);
				logger.debug("Remaining text in buffer: {}", remainingText);
			}
			
			// Translate and synthesize the complete sentence(s)
			translateAndSend(completeSentences, 1.0, true);
		}
	}

	private void checkForPause() {
		long timeSinceLastResult = System.currentTimeMillis() - lastResultTimestamp;
		
		// If we have buffered text and pause threshold exceeded, process the buffer
		if (timeSinceLastResult >= PAUSE_THRESHOLD_MS) {
			synchronized(textBuffer) {
				if (textBuffer.length() > 0) {
					String bufferedText = textBuffer.toString().trim();
					
					// Only process if we haven't already processed it as a sentence
					// Check if it ends with punctuation (sentence) - if not, it's a pause
					boolean endsWithPunctuation = bufferedText.endsWith(".") || 
												  bufferedText.endsWith("!") || 
												  bufferedText.endsWith("?");
					
					if (!endsWithPunctuation) {
						logger.info("Pause detected after {} ms, processing buffered text: {}", timeSinceLastResult, bufferedText);
						String processText = bufferedText;
						textBuffer.setLength(0);
						lastResultTimestamp = System.currentTimeMillis(); // Reset timer
						
						// Process the buffered text
						translateAndSend(processText, 1.0, true);
					}
				}
			}
		}
	}

	private void shutdownPauseDetector() {
		if (pauseDetector != null) {
			pauseDetector.shutdown();
			try {
				if (!pauseDetector.awaitTermination(5, TimeUnit.SECONDS)) {
					pauseDetector.shutdownNow();
				}
			} catch (InterruptedException e) {
				pauseDetector.shutdownNow();
				Thread.currentThread().interrupt();
			}
		}
	}

	private void translateAndSend(String transcriptText, double confidence, boolean shouldSynthesize) {
		try {
			if (session.isOpen() && !transcriptText.isEmpty()) {
				// Check if this synthesis should be skipped
				boolean skipSynthesis = (boolean) session.getAttributes().getOrDefault("skipNextSynthesis", false);
				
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
				
				// Synthesize audio from translated text only if requested and not skipped
				if (shouldSynthesize && !skipSynthesis) {
					synthesizeSpeech(translatedText);
				}
				
				// Reset skip synthesis flag after processing
				if (skipSynthesis) {
					session.getAttributes().put("skipNextSynthesis", false);
					logger.info("Skip synthesis flag reset for session: {}", session.getId());
				}
			} else if (!session.isOpen()) {
				logger.warn("Session not open, cannot send transcript");
			}
		} catch (Exception e) {
			logger.error("Error sending transcript", e);
		}
	}

	private void synthesizeSpeech(String translatedText) {
		// Run in separate thread to avoid blocking
		new Thread(() -> {
			try {
				String voiceId = getPollyVoiceId(targetLanguage);
				logger.info("Starting Polly synthesis with voice: {} for text: {}", voiceId, translatedText);
				
				SynthesizeSpeechRequest synthesizeRequest = SynthesizeSpeechRequest.builder()
						.text(translatedText)
						.outputFormat(OutputFormat.MP3)
						.voiceId(VoiceId.fromValue(voiceId))
						.build();
				
				logger.info("Calling Polly synthesizeSpeech...");
				byte[] audioBytes = pollyClient.synthesizeSpeech(synthesizeRequest).readAllBytes();
				
				logger.info("Synthesized audio: {} bytes", audioBytes.length);
				
				// Send audio as binary message
				if (session.isOpen()) {
					logger.info("Session is open, sending binary message with {} bytes", audioBytes.length);
					BinaryMessage binaryMessage = new BinaryMessage(audioBytes);
					session.sendMessage(binaryMessage);
					logger.info("Sent synthesized audio to client");
				} else {
					logger.warn("Session is not open, cannot send audio");
				}
			} catch (Exception e) {
				logger.error("Error synthesizing speech", e);
			}
		}).start();
	}

	private String getPollyVoiceId(String languageCode) {
		switch (languageCode.toLowerCase()) {
			case "en": return "Joanna";
			case "es": return "Lucia";
			case "fr": return "Celine";
			case "de": return "Hans";
			case "it": return "Giorgio";
			case "pt": return "Vitoria";
			case "ru": return "Maxim";
			case "zh": return "Zhiyu";
			case "ja": return "Mizuki";
			case "ko": return "Seoyeon";
			case "ar": return "Zeina";
			case "hi": return "Aditi";
			default: return "Joanna";
		}
	}

	private String escapeJson(String str) {
		if (str == null) return "";
		return str.replace("\"", "\\\"").replace("\n", "\\n").replace("\r", "\\r");
	}
}
