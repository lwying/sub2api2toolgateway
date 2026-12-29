package service

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestOpenAIImageOutputCounter_TextOnlyMessage(t *testing.T) {
	// Simulate a text-only response from /v1/responses
	// The response.output_item.done event for a text message
	sseBody := `data: {"type":"response.created","response":{"id":"resp_123"}}

data: {"type":"response.in_progress","response":{"id":"resp_123"}}

data: {"type":"response.output_item.added","item":{"id":"item_1","type":"message","role":"assistant","status":"in_progress"}}

data: {"type":"response.output_text.delta","item_id":"item_1","output_index":0,"content_index":0,"delta":"Hello"}

data: {"type":"response.output_text.done","item_id":"item_1","output_index":0,"content_index":0,"text":"Hello"}

data: {"type":"response.output_item.done","item":{"id":"item_1","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"Hello"}]}}

data: {"type":"response.completed","response":{"id":"resp_123","output":[{"id":"item_1","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"Hello"}]}],"usage":{"input_tokens":10,"output_tokens":5}}}

data: [DONE]`

	count := countOpenAIImageOutputsFromSSEBody(sseBody)
	if count != 0 {
		t.Errorf("expected 0 images for text-only message, got %d", count)
	}
}

func TestOpenAIImageOutputCounter_NestedSub2API_StandardResponse(t *testing.T) {
	// Simulate what a nested sub2api setup receives
	// When the upstream sub2api returns a standard response, the downstream
	// sub2api receives SSE events. This test verifies that no false positives
	// occur.
	sseBody := `data: {"type":"response.created","response":{"id":"resp_nested_1","object":"response","status":"in_progress"}}

data: {"type":"response.in_progress","response":{"id":"resp_nested_1","object":"response","status":"in_progress"}}

data: {"type":"response.output_item.added","item":{"id":"item_nested_1","type":"message","role":"assistant","status":"in_progress"}}

data: {"type":"response.output_text.delta","item_id":"item_nested_1","output_index":0,"content_index":0,"delta":"你好"}

data: {"type":"response.output_text.done","item_id":"item_nested_1","output_index":0,"content_index":0,"text":"你好！有什么我可以帮助你的吗？"}

data: {"type":"response.output_item.done","item":{"id":"item_nested_1","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"你好！有什么我可以帮助你的吗？"}]}}

data: {"type":"response.completed","response":{"id":"resp_nested_1","object":"response","status":"completed","output":[{"id":"item_nested_1","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"你好！有什么我可以帮助你的吗？"}]}],"usage":{"input_tokens":15,"output_tokens":12}}}

data: [DONE]`

	count := countOpenAIImageOutputsFromSSEBody(sseBody)
	if count != 0 {
		t.Errorf("expected 0 images for nested sub2api text-only response, got %d", count)
	}
}

func TestOpenAIImageOutputCounter_JSONResponse_TextOnly(t *testing.T) {
	// Simulate JSON response (non-streaming) for text-only message
	jsonBody := `{
		"id": "resp_json_1",
		"object": "response",
		"status": "completed",
		"output": [
			{
				"id": "item_json_1",
				"type": "message",
				"role": "assistant",
				"status": "completed",
				"content": [
					{
						"type": "output_text",
						"text": "Hello!"
					}
				]
			}
		],
		"usage": {
			"input_tokens": 10,
			"output_tokens": 5
		}
	}`

	count := countOpenAIResponseImageOutputsFromJSONBytes([]byte(jsonBody))
	if count != 0 {
		t.Errorf("expected 0 images for text-only JSON response, got %d", count)
	}
}

func TestOpenAIImageOutputCounter_DataArray_FalsePositive(t *testing.T) {
	// Test: SSE events in /v1/responses should NOT have a "data" array field,
	// but if one is present with actual image URLs, it should be counted.
	// The bug was that addDataArray counted ALL array elements without checking
	// if they contained actual image output (url/b64_json).
	//
	// Test 1: data array with non-image objects should NOT count
	sseWithNonImageData := `data: {"type":"response.completed","response":{"id":"resp_1","output":[{"id":"item_1","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"Hello"}]}]},"data":[{"id":"not_an_image","status":"done"}]}

data: [DONE]`

	count := countOpenAIImageOutputsFromSSEBody(sseWithNonImageData)
	if count != 0 {
		t.Errorf("expected 0 images for data array without image output, got %d", count)
	}

	// Test 2: data array with actual image output should still count correctly
	sseWithImageData := `data: {"type":"response.completed","response":{"id":"resp_1","output":[]},"data":[{"url":"https://example.com/img.png"}]}

data: [DONE]`

	count2 := countOpenAIImageOutputsFromSSEBody(sseWithImageData)
	if count2 != 1 {
		t.Errorf("expected 1 image for data array with image URL, got %d", count2)
	}
}

func TestOpenAIImageOutputCounter_JSONResponse_DataArray_FalsePositive(t *testing.T) {
	// Test: JSON responses in /v1/responses should NOT have a "data" array field.
	// But if one is present with non-image objects, it should NOT cause false counting.
	jsonWithNonImageData := `{
		"id": "resp_1",
		"object": "response",
		"status": "completed",
		"output": [
			{
				"id": "item_1",
				"type": "message",
				"role": "assistant",
				"status": "completed",
				"content": [{"type": "output_text", "text": "Hello"}]
			}
		],
		"data": [
			{"id": "not_an_image", "status": "done"}
		],
		"usage": {"input_tokens": 10, "output_tokens": 5}
	}`

	count := countOpenAIResponseImageOutputsFromJSONBytes([]byte(jsonWithNonImageData))
	if count != 0 {
		t.Errorf("expected 0 images for data array without image output, got %d", count)
	}

	// Test: data array with actual image output should still count correctly
	jsonWithImageData := `{
		"id": "resp_1",
		"object": "response",
		"output": [],
		"data": [
			{"url": "https://example.com/img.png"}
		]
	}`

	count2 := countOpenAIResponseImageOutputsFromJSONBytes([]byte(jsonWithImageData))
	if count2 != 1 {
		t.Errorf("expected 1 image for data array with image URL, got %d", count2)
	}
}

func TestOpenAIImageOutputCounter_PassthroughSSEToJSON_Conversion(t *testing.T) {
	// Simulate the scenario in handlePassthroughSSEToJSON where extractCodexFinalResponse
	// successfully extracts the response JSON, then countOpenAIResponseImageOutputsFromJSONBytes
	// is called on the extracted response object.
	//
	// The extracted response is just the "response" field from the "response.done" event.
	// This should NOT have a "data" array.
	extractedResponse := `{
		"id": "resp_extracted_1",
		"object": "response",
		"status": "completed",
		"output": [
			{
				"id": "item_ext_1",
				"type": "message",
				"role": "assistant",
				"status": "completed",
				"content": [{"type": "output_text", "text": "Hello"}]
			}
		],
		"usage": {"input_tokens": 10, "output_tokens": 5}
	}`

	count := countOpenAIResponseImageOutputsFromJSONBytes([]byte(extractedResponse))
	if count != 0 {
		t.Errorf("expected 0 images for extracted response JSON, got %d", count)
	}
}

func TestOpenAIImageOutputCounter_AddDataArray_FromVariousSources(t *testing.T) {
	// Test various JSON payloads that might trigger addDataArray
	tests := []struct {
		name     string
		json     string
		expected int
	}{
		{
			name: "standard response.done event",
			json: `{"type":"response.done","response":{"id":"r1","output":[{"type":"message","id":"m1","content":[{"type":"output_text","text":"hi"}]}]}}`,
		},
		{
			name: "response with null data field",
			json: `{"type":"response.done","response":{"id":"r1","output":[]},"data":null}`,
		},
		{
			name: "response with empty data array",
			json: `{"type":"response.done","response":{"id":"r1","output":[]},"data":[]}`,
		},
		{
			name: "response with single-element data array",
			json: `{"type":"response.done","response":{"id":"r1","output":[]},"data":[{"url":"https://example.com/img.png"}]}`,
		},
		{
			name: "image_generation.completed event without result",
			json: `{"type":"image_generation.completed","item":{"type":"image_generation.completed","id":"call_1"}}`,
		},
		{
			name: "output_item with empty type",
			json: `{"type":"response.output_item.done","item":{"id":"x1","status":"completed"}}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			counter := newOpenAIImageOutputCounter()
			counter.AddSSEData([]byte(tt.json))
			count := counter.Count()
			t.Logf("  count=%d (maxDataCount=%d, count=%d)", count, counter.maxDataCount, counter.count)
		})
	}
}

func TestOpenAIImageOutputCounter_AddJSONResponse_Exported(t *testing.T) {
	tests := []struct {
		name string
		json string
	}{
		{
			name: "standard /v1/responses JSON response",
			json: `{"id":"r1","object":"response","output":[{"type":"message","id":"m1","content":[{"type":"output_text","text":"hi"}]}],"usage":{"input_tokens":10,"output_tokens":5}}`,
		},
		{
			name: "response with data field (like /v1/images/generations)",
			json: `{"id":"r1","object":"response","output":[{"type":"message","id":"m1","content":[{"type":"output_text","text":"hi"}]}],"data":[{"url":"https://example.com/img.png"}],"usage":{"input_tokens":10,"output_tokens":5}}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			count := countOpenAIResponseImageOutputsFromJSONBytes([]byte(tt.json))
			t.Logf("  count=%d", count)
		})
	}
}

func TestOpenAIImageOutputCounter_PartialImageStructuredFilter(t *testing.T) {
	t.Run("completed_item_with_partial_images_param_and_prompt_mention_still_counts", func(t *testing.T) {
		sseBody := `data: {"type":"response.output_item.done","item":{"id":"img_1","type":"image_generation_call","status":"completed","partial_images":2,"revised_prompt":"Diagram showing a partial_image pipeline","size":"1024x1024","result":"iVBORw0KGgo="}}

data: {"type":"response.completed","response":{"id":"resp_1","output":[{"id":"img_1","type":"image_generation_call","status":"completed","partial_images":2,"revised_prompt":"Diagram showing a partial_image pipeline","size":"1024x1024","result":"iVBORw0KGgo="}]}}

data: [DONE]`

		counter := newOpenAIImageOutputCounter()
		counter.AddSSEBody(sseBody)
		if got := counter.Count(); got != 1 {
			t.Fatalf("expected 1 completed image, got %d", got)
		}
		sizes := counter.Sizes()
		if len(sizes) != 1 || sizes[0] != "1024x1024" {
			t.Fatalf("expected size 1024x1024, got %v", sizes)
		}
	})

	t.Run("actual_partial_preview_items_remain_filtered", func(t *testing.T) {
		sseBody := `data: {"type":"response.image_generation_call.partial_image","item_id":"img_1","partial_image_index":0,"partial_image_b64":"AAAA"}

data: {"type":"response.output_item.done","item":{"id":"img_2","type":"image_generation_call","status":"partial_image","result":"BBBB"}}

data: {"type":"response.output_item.done","item":{"id":"img_3","type":"image_generation_call","status":"in_progress","result":"CCCC"}}

data: {"type":"response.output_item.done","item":{"id":"img_4","type":"image_generation_call","status":"completed","partial_image_b64":"DDDD","result":"EEEE"}}

data: [DONE]`

		if got := countOpenAIImageOutputsFromSSEBody(sseBody); got != 0 {
			t.Fatalf("expected 0 images for partial preview items, got %d", got)
		}
	})
}

func TestOpenAIWSPassthroughImageTracker_PerTurnAndTotalAccounting(t *testing.T) {
	tracker := newOpenAIWSPassthroughImageTracker()

	// Turn 1: 2 images (one with partial_images config echoed, one deduplicated across done+completed).
	tracker.Observe(coderws.MessageText, []byte(`{"type":"response.output_item.done","item":{"id":"img_a","type":"image_generation_call","status":"completed","partial_images":1,"size":"1024x1024","result":"AAA"}}`))
	tracker.Observe(coderws.MessageText, []byte(`{"type":"response.completed","response":{"id":"resp_1","output":[{"id":"img_a","type":"image_generation_call","status":"completed","size":"1024x1024","result":"AAA"},{"id":"img_b","type":"image_generation_call","status":"completed","size":"1536x1024","result":"BBB"}]}}`))
	c1, s1 := tracker.CompleteTurn()
	require.Equal(t, 2, c1)
	require.Equal(t, []string{"1024x1024", "1536x1024"}, s1)

	// Turn 2: text-only turn must report 0 images without bleeding Turn 1 counts.
	tracker.Observe(coderws.MessageText, []byte(`{"type":"response.completed","response":{"id":"resp_2","output":[{"id":"msg_1","type":"message","content":[{"type":"output_text","text":"hello"}]}]}}`))
	c2, s2 := tracker.CompleteTurn()
	require.Equal(t, 0, c2)
	require.Empty(t, s2)

	// Unfinished turn 3 emits one completed image item before disconnect.
	tracker.Observe(coderws.MessageText, []byte(`{"type":"response.output_item.done","item":{"id":"img_c","type":"image_generation_call","status":"completed","size":"1024x1024","result":"CCC"}}`))
	totalCount, totalSizes := tracker.Finish()
	require.Equal(t, 3, totalCount)
	require.Equal(t, []string{"1024x1024", "1536x1024", "1024x1024"}, totalSizes)
}

func TestOpenAICompatResponsesPaths_CountImageGenerationOutputs(t *testing.T) {
	sse := strings.Join([]string{
		`event: response.created`,
		`data: {"type":"response.created","response":{"id":"resp_img","model":"gpt-image-2.5-sunburst","status":"in_progress"}}`,
		``,
		`event: response.output_item.done`,
		`data: {"type":"response.output_item.done","output_index":0,"item":{"id":"img_1","type":"image_generation_call","status":"completed","size":"1024x1024","result":"iVBORw0KGgo="}}`,
		``,
		`event: response.completed`,
		`data: {"type":"response.completed","response":{"id":"resp_img","model":"gpt-image-2.5-sunburst","status":"completed","output":[{"id":"img_1","type":"image_generation_call","status":"completed","size":"1024x1024","result":"iVBORw0KGgo="}],"usage":{"input_tokens":20,"output_tokens":10}}}`,
		``,
		`data: [DONE]`,
		``,
	}, "\n")

	svc := &OpenAIGatewayService{}
	account := &Account{ID: 1, Platform: PlatformOpenAI, Type: AccountTypeAPIKey}

	newResp := func() *http.Response {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}, "X-Request-Id": []string{"req_img"}},
			Body:       io.NopCloser(strings.NewReader(sse)),
		}
	}

	t.Run("chat_buffered", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		res, err := svc.handleChatBufferedStreamingResponse(newResp(), c, account, "gpt-image-2.5-sunburst", "gpt-image-2.5-sunburst", "gpt-image-2.5-sunburst", time.Now())
		require.NoError(t, err)
		require.Equal(t, 1, res.ImageCount)
		require.Equal(t, []string{"1024x1024"}, res.ImageOutputSizes)
	})

	t.Run("chat_streaming", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		res, err := svc.handleChatStreamingResponse(newResp(), c, account, "gpt-image-2.5-sunburst", "gpt-image-2.5-sunburst", "gpt-image-2.5-sunburst", time.Now(), 64)
		require.NoError(t, err)
		require.Equal(t, 1, res.ImageCount)
		require.Equal(t, []string{"1024x1024"}, res.ImageOutputSizes)
	})

	t.Run("messages_buffered", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		res, err := svc.handleAnthropicBufferedStreamingResponse(newResp(), c, account, "gpt-image-2.5-sunburst", "gpt-image-2.5-sunburst", "gpt-image-2.5-sunburst", time.Now())
		require.NoError(t, err)
		require.Equal(t, 1, res.ImageCount)
		require.Equal(t, []string{"1024x1024"}, res.ImageOutputSizes)
	})

	t.Run("messages_streaming", func(t *testing.T) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
		res, err := svc.handleAnthropicStreamingResponse(newResp(), c, account, "gpt-image-2.5-sunburst", "gpt-image-2.5-sunburst", "gpt-image-2.5-sunburst", time.Now())
		require.NoError(t, err)
		require.Equal(t, 1, res.ImageCount)
		require.Equal(t, []string{"1024x1024"}, res.ImageOutputSizes)
	})
}
