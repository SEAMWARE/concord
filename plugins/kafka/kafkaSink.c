//
// FILE            kafkaSink.c - the Kafka sink: each record a message
//
// Copyright 2026 Seamware
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// The way into Spark (Structured Streaming), Flink, and Snowflake (its Kafka connector). librdkafka, an idempotent
// producer with acks=all: a batch is durable when every message of it has been acknowledged by all in-sync
// replicas - write waits for the delivery reports (rd_kafka_flush) and returns 0 only if none failed.
//
//   topic    --kafkaTopic; with --kafkaTopicPerType, <kafkaTopic>.<entity type> (characters Kafka does not allow
//            in a topic name become '_')
//   key      the entity id - a partition keeps one entity's changes in order. A gap record: the source.
//   value    the record as JSON (concordRecordJson.c - the same as the jsonl sink's lines)
//
#include <stdio.h>                       // snprintf
#include <stdlib.h>                      // calloc, free
#include <string.h>                      // strdup, strtok_r, strlen

#include <librdkafka/rdkafka.h>          // rd_kafka_*

#include "corArgs/CorArg.h"              // CorArg, CORARGS_END

#include "ConcordSink.h"                  // ConcordSinkDriver, ConcordRecord
#include "concordRecordJson.h"            // concordRecordJson



typedef struct KafkaSink
{
  char                   name[64];
  const ConcordSinkHost*  hostP;
  rd_kafka_t*            rk;
  ConcordJsonBuf          buf;
  int                    failures;        // delivery reports with an error, in the current batch
  char                   firstError[256];
} KafkaSink;



static char* kafkaBrokers      = NULL;
static char* kafkaTopic        = NULL;
static bool  kafkaTopicPerType = false;
static char* kafkaConfig       = NULL;
static int   kafkaFlushTimeout = 60;

static CorArg kafkaArgV[] =
{
  CORARGS_SEPARATOR("The kafka sink"),
  { "--kafkaBrokers",      NULL, CorArgString,   (void*) &kafkaBrokers,      CorArgOpt, (void*) "localhost:9092", NULL,            NULL,          "the Kafka bootstrap servers" },
  { "--kafkaTopic",        NULL, CorArgString,   (void*) &kafkaTopic,        CorArgOpt, (void*) "concord.records", NULL,            NULL,          "the topic (the prefix, with --kafkaTopicPerType)" },
  { "--kafkaTopicPerType", NULL, CorArgBool,     (void*) &kafkaTopicPerType, CorArgOpt, (void*) false,            (void*) false,   (void*) true,  "a topic per entity type: <kafkaTopic>.<type>" },
  { "--kafkaConfig",       NULL, CorArgString,   (void*) &kafkaConfig,       CorArgOpt, NULL,                     NULL,            NULL,          "more librdkafka properties, name=value,name=value (security.protocol, sasl.*, compression.type, ...)" },
  { "--kafkaFlushTimeout", NULL, CorArgDuration, (void*) &kafkaFlushTimeout, CorArgOpt, (void*) 60,               (void*) 1,       (void*) 3600,  "how long a batch may wait for its delivery reports before it counts as not written" },
  CORARGS_END
};



// -----------------------------------------------------------------------------
//
// sinkLog -
//
static void sinkLog(KafkaSink* sP, int severity, const char* funcName, int lineNo, const char* msg)
{
  sP->hostP->log(severity, sP->name, __FILE__, lineNo, funcName, msg);
}



// -----------------------------------------------------------------------------
//
// deliveryReport - librdkafka's callback, run from rd_kafka_poll / rd_kafka_flush in the writing thread
//
static void deliveryReport(rd_kafka_t* rk, const rd_kafka_message_t* msgP, void* opaque)
{
  (void) rk;
  KafkaSink* sP = (KafkaSink*) opaque;

  if (msgP->err != RD_KAFKA_RESP_ERR_NO_ERROR)
  {
    if (sP->failures == 0)
      snprintf(sP->firstError, sizeof(sP->firstError), "%s", rd_kafka_err2str(msgP->err));
    ++sP->failures;
  }
}



// -----------------------------------------------------------------------------
//
// librdkafkaLog - librdkafka's own messages into concord's log, not to stderr. Its levels are syslog's: 0-3 errors,
// 4 warnings, 5-6 information, 7 debug.
//
static void librdkafkaLog(const rd_kafka_t* rk, int level, const char* fac, const char* buf)
{
  KafkaSink* sP = (KafkaSink*) rd_kafka_opaque(rk);
  char       msg[1024];
  int        severity = (level <= 3) ? 'E' : (level == 4) ? 'W' : (level <= 6) ? 'I' : 'T';

  snprintf(msg, sizeof(msg), "librdkafka %s: %s", fac, buf);
  sinkLog(sP, severity, __FUNCTION__, __LINE__, msg);
}



// -----------------------------------------------------------------------------
//
// confSet -
//
static bool confSet(KafkaSink* sP, rd_kafka_conf_t* confP, const char* name, const char* value)
{
  char errstr[512];

  if (rd_kafka_conf_set(confP, name, value, errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK)
  {
    char msg[700];
    snprintf(msg, sizeof(msg), "%s=%s: %s", name, value, errstr);
    sinkLog(sP, 'E', __FUNCTION__, __LINE__, msg);
    return false;
  }

  return true;
}



// -----------------------------------------------------------------------------
//
// kafkaInit -
//
static void* kafkaInit(const char* name, const ConcordSinkHost* hostP)
{
  KafkaSink* sP = calloc(1, sizeof(KafkaSink));
  char       msg[1200];
  char       errstr[512];

  snprintf(sP->name, sizeof(sP->name), "%s", name);
  sP->hostP = hostP;
  concordJsonBufInit(&sP->buf);

  rd_kafka_conf_t* confP = rd_kafka_conf_new();

  bool ok = confSet(sP, confP, "bootstrap.servers",  kafkaBrokers) &&
            confSet(sP, confP, "enable.idempotence", "true")       &&
            confSet(sP, confP, "acks",               "all")        &&
            confSet(sP, confP, "linger.ms",          "5");

  if ((ok == true) && (kafkaConfig != NULL) && (kafkaConfig[0] != 0))
  {
    char* list = strdup(kafkaConfig);
    char* save = NULL;

    for (char* pair = strtok_r(list, ",", &save); (pair != NULL) && (ok == true); pair = strtok_r(NULL, ",", &save))
    {
      char* eq = strchr(pair, '=');
      if (eq == NULL)
      {
        snprintf(msg, sizeof(msg), "--kafkaConfig: '%s' is not name=value", pair);
        sinkLog(sP, 'E', __FUNCTION__, __LINE__, msg);
        ok = false;
        break;
      }

      *eq = 0;
      ok  = confSet(sP, confP, pair, eq + 1);
    }

    free(list);
  }

  if (ok == false)
  {
    rd_kafka_conf_destroy(confP);
    free(sP);
    return NULL;
  }

  rd_kafka_conf_set_opaque(confP, sP);
  rd_kafka_conf_set_dr_msg_cb(confP, deliveryReport);
  rd_kafka_conf_set_log_cb(confP, librdkafkaLog);

  sP->rk = rd_kafka_new(RD_KAFKA_PRODUCER, confP, errstr, sizeof(errstr));   // takes confP - on success only
  if (sP->rk == NULL)
  {
    snprintf(msg, sizeof(msg), "no Kafka producer: %s", errstr);
    sinkLog(sP, 'E', __FUNCTION__, __LINE__, msg);
    rd_kafka_conf_destroy(confP);
    free(sP);
    return NULL;
  }

  snprintf(msg, sizeof(msg), "Kafka %s, topic %s%s (librdkafka %s)", kafkaBrokers, kafkaTopic, kafkaTopicPerType ? ".<type>" : "", rd_kafka_version_str());
  sinkLog(sP, 'I', __FUNCTION__, __LINE__, msg);

  return sP;
}



// -----------------------------------------------------------------------------
//
// topicName - the record's topic into buf
//
static const char* topicName(const ConcordRecord* recP, char* buf, int bufLen)
{
  if ((kafkaTopicPerType == false) || (recP->entityType == NULL))
    return kafkaTopic;

  int len = snprintf(buf, bufLen, "%s.%s", kafkaTopic, recP->entityType);
  if (len >= bufLen)
    len = bufLen - 1;

  //
  // A Kafka topic name: [a-zA-Z0-9._-], at most 249 characters. An entity type may be an IRI or carry several
  // types (comma-separated): everything else becomes '_'.
  //
  for (int ix = strlen(kafkaTopic) + 1; ix < len; ix++)
  {
    char c = buf[ix];
    if (!(((c >= 'a') && (c <= 'z')) || ((c >= 'A') && (c <= 'Z')) || ((c >= '0') && (c <= '9')) || (c == '.') || (c == '_') || (c == '-')))
      buf[ix] = '_';
  }

  if (len > 249)
    buf[249] = 0;

  return buf;
}



// -----------------------------------------------------------------------------
//
// kafkaWrite -
//
static int kafkaWrite(void* sinkP, const ConcordRecord* recordV, int records)
{
  KafkaSink* sP = (KafkaSink*) sinkP;
  char       msg[700];
  char       topicBuf[256];

  sP->failures      = 0;
  sP->firstError[0] = 0;

  for (int ix = 0; ix < records; ix++)
  {
    const ConcordRecord* recP = &recordV[ix];
    const char*         key  = (recP->entityId != NULL) ? recP->entityId : recP->source;

    sP->buf.len = 0;
    concordRecordJson(&sP->buf, recP);

    while (1)
    {
      rd_kafka_resp_err_t err = rd_kafka_producev(sP->rk,
                                                  RD_KAFKA_V_TOPIC(topicName(recP, topicBuf, sizeof(topicBuf))),
                                                  RD_KAFKA_V_KEY((void*) key, strlen(key)),
                                                  RD_KAFKA_V_VALUE(sP->buf.buf, sP->buf.len),
                                                  RD_KAFKA_V_MSGFLAGS(RD_KAFKA_MSG_F_COPY),
                                                  RD_KAFKA_V_END);

      if (err == RD_KAFKA_RESP_ERR_NO_ERROR)
        break;

      if (err == RD_KAFKA_RESP_ERR__QUEUE_FULL)
      {
        rd_kafka_poll(sP->rk, 100);     // the local queue is full: let deliveries drain it
        continue;
      }

      snprintf(msg, sizeof(msg), "a record could not be produced: %s", rd_kafka_err2str(err));
      sinkLog(sP, 'E', __FUNCTION__, __LINE__, msg);

      rd_kafka_flush(sP->rk, kafkaFlushTimeout * 1000);    // what was produced goes out or fails; the batch comes again
      return -1;
    }

    rd_kafka_poll(sP->rk, 0);
  }

  //
  // Durable only when every message of the batch has its delivery report, without an error
  //
  if (rd_kafka_flush(sP->rk, kafkaFlushTimeout * 1000) != RD_KAFKA_RESP_ERR_NO_ERROR)
  {
    snprintf(msg, sizeof(msg), "%d record(s) not acknowledged within %d s", rd_kafka_outq_len(sP->rk), kafkaFlushTimeout);
    sinkLog(sP, 'W', __FUNCTION__, __LINE__, msg);
    return -1;
  }

  if (sP->failures > 0)
  {
    snprintf(msg, sizeof(msg), "%d of %d record(s) failed: %s", sP->failures, records, sP->firstError);
    sinkLog(sP, 'W', __FUNCTION__, __LINE__, msg);
    return -1;
  }

  return 0;
}



// -----------------------------------------------------------------------------
//
// kafkaClose -
//
static void kafkaClose(void* sinkP)
{
  KafkaSink* sP = (KafkaSink*) sinkP;

  rd_kafka_flush(sP->rk, kafkaFlushTimeout * 1000);
  rd_kafka_destroy(sP->rk);

  concordJsonBufRelease(&sP->buf);
  free(sP);
}



// -----------------------------------------------------------------------------
//
// sinkRegister - the one symbol concord looks for
//
__attribute__((visibility("default"))) int sinkRegister(ConcordSinkDriver* driverP)
{
  driverP->alias      = "kafka";
  driverP->version    = "0.1.0";
  driverP->abiVersion = CONCORD_SINK_ABI_VERSION;
  driverP->args       = kafkaArgV;
  driverP->init       = kafkaInit;
  driverP->write      = kafkaWrite;
  driverP->close      = kafkaClose;

  return 0;
}
