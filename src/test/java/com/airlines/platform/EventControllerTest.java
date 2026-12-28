package com.airlines.platform;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.concurrent.CompletableFuture;
import org.apache.avro.generic.GenericRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(EventController.class)
class EventControllerTest {
    @Autowired MockMvc mvc;
    @MockBean KafkaTemplate<String, GenericRecord> kafka;

    @Test
    void acceptsValidSearchOnlyAfterPublication() throws Exception {
        when(kafka.send(eq("flight-search"), eq(null), any(Long.class), eq("BOM-DEL"), any(GenericRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(null));
        mvc.perform(post("/events/searches").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"routeId\":\"BOM-DEL\",\"travelDate\":\"2030-01-01\",\"passengers\":1}"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.eventId").isString());
        verify(kafka).send(eq("flight-search"), eq(null), any(Long.class), eq("BOM-DEL"), any(GenericRecord.class));
    }

    @Test
    void rejectsInvalidSearchBeforePublishing() throws Exception {
        mvc.perform(post("/events/searches").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"routeId\":\"\",\"travelDate\":\"2030-01-01\",\"passengers\":0}"))
                .andExpect(status().isBadRequest());
        verify(kafka, never()).send(anyString(), isNull(), any(Long.class), anyString(), any(GenericRecord.class));
    }
}
