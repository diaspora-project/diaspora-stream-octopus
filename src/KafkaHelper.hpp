#ifndef OCTOPUS_KAFKA_HELPER_H
#define OCTOPUS_KAFKA_HELPER_H

#include "octopus/KafkaConf.hpp"
#include <diaspora/Exception.hpp>
#include <librdkafka/rdkafka.h>
#include <string>
#include <memory>

#ifdef OCTOPUS_HAS_AWS
#include "AwsMskIamSigner.hpp"
#include "OctopusAdmin.hpp"
#endif

namespace octopus {

#ifdef OCTOPUS_HAS_AWS
/**
 * @brief Generates a token for AWS MSK IAM authentication.
 *
 * With an "octopus" object in the configuration, a new key from the Octopus
 * service signs it. Otherwise the AWS key from the environment does.
 *
 * @param config The top-level JSON configuration object
 */
static inline AwsMskIamSigner::Token generateAwsMskIamToken(const nlohmann::json& config) {
    auto region = config["aws_msk_iam"]["region"].get<std::string>();
    if (!config.contains("octopus"))
        return AwsMskIamSigner{region}.generateToken();

    auto key = OctopusAdmin{config, ""}.createKey();
    auto credentials = std::make_shared<Aws::Auth::SimpleAWSCredentialsProvider>(
        key["access_key"].get<std::string>(),
        key["secret_key"].get<std::string>(),
        key["session_token"].get<std::string>());
    auto token = AwsMskIamSigner{region, credentials}.generateToken();
    // librdkafka asks for the next token before this one expires
    token.expiration_ms = key["expires_at"].get<int64_t>() * 1000;
    return token;
}

/**
 * @brief Sets up AWS MSK IAM authentication for a Kafka configuration.
 *
 * This function configures the rd_kafka_conf_t with the necessary settings
 * for AWS MSK IAM authentication and sets up the OAuth token refresh callback.
 *
 * @param conf The Kafka configuration object to modify
 * @param config The top-level JSON configuration object. The callback uses it,
 *        so it has to outlive the rd_kafka_t instance.
 */
static inline void setupAwsMskIamAuth(rd_kafka_conf_t* conf, const nlohmann::json& config) {
    char errstr[512];

    // Set security protocol and SASL mechanism
    if (rd_kafka_conf_set(conf, "security.protocol", "SASL_SSL",
                          errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
        throw diaspora::Exception{"Failed to set security.protocol: " + std::string{errstr}};
    }

    if (rd_kafka_conf_set(conf, "sasl.mechanisms", "OAUTHBEARER",
                          errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
        throw diaspora::Exception{"Failed to set sasl.mechanisms: " + std::string{errstr}};
    }

    // Set up the OAuth bearer token refresh callback
    // The background thread will run it, see setAwsOauthTokenIfConfigured
    rd_kafka_conf_enable_sasl_queue(conf, 1);

    rd_kafka_conf_set_oauthbearer_token_refresh_cb(
        conf,
        [](rd_kafka_t* rk, const char* oauthbearer_config, void* opaque) {
            (void)oauthbearer_config; // Unused parameter
            try {
                auto token = generateAwsMskIamToken(*static_cast<const nlohmann::json*>(opaque));
                char errstr_token[512];
                rd_kafka_resp_err_t err = rd_kafka_oauthbearer_set_token(
                    rk,
                    token.token.c_str(),
                    token.expiration_ms,
                    "",
                    nullptr, 0,
                    errstr_token,
                    sizeof(errstr_token));
                if (err != RD_KAFKA_RESP_ERR_NO_ERROR) {
                    rd_kafka_oauthbearer_set_token_failure(rk, errstr_token);
                }
            } catch (const std::exception& ex) {
                rd_kafka_oauthbearer_set_token_failure(rk, ex.what());
            }
        }
    );

    // Set the opaque pointer to our configuration
    rd_kafka_conf_set_opaque(conf, const_cast<nlohmann::json*>(&config));
}
#endif

/**
 * @brief Configures AWS MSK IAM authentication if enabled in the configuration.
 *
 * This function checks if the top-level configuration contains AWS MSK IAM settings
 * and applies them if present. The configuration should contain an "aws_msk_iam"
 * object with a "region" field at the top level.
 *
 * Example configuration:
 * {
 *   "kafka": {
 *     "bootstrap.servers": "..."
 *   },
 *   "aws_msk_iam": {
 *     "region": "us-east-1"
 *   }
 * }
 *
 * @param conf The rd_kafka_conf_t to configure
 * @param config The top-level JSON configuration object
 */
static inline void applyAwsAuthIfConfigured(rd_kafka_conf_t* conf, const nlohmann::json& config) {
#ifdef OCTOPUS_HAS_AWS
    if (config.is_object() &&
        config.contains("aws_msk_iam") &&
        config["aws_msk_iam"].is_object()) {

        const auto& aws_config = config["aws_msk_iam"];

        if (aws_config.contains("region") && aws_config["region"].is_string()) {
            setupAwsMskIamAuth(conf, config);
        } else {
            throw diaspora::Exception{
                "AWS MSK IAM configuration requires a 'region' field"};
        }
    }
#else
    (void)conf;
    (void)kafka_config;
#endif
}

/**
 * @brief Lets the background thread of an rd_kafka_t instance set its
 * OAUTHBEARER token, now and each time before it expires. Otherwise the refresh
 * callback fires only while the application polls the instance.
 */
static inline void setAwsOauthTokenIfConfigured(rd_kafka_t* rk, const nlohmann::json& config) {
#ifdef OCTOPUS_HAS_AWS
    if (config.is_object() &&
        config.contains("aws_msk_iam") &&
        config["aws_msk_iam"].is_object()) {

        if (auto err = rd_kafka_sasl_background_callbacks_enable(rk)) {
            std::string errstr = rd_kafka_error_string(err);
            rd_kafka_error_destroy(err);
            throw diaspora::Exception{"Failed to set OAUTHBEARER token: " + errstr};
        }
    }
#else
    (void)rk;
    (void)config;
#endif
}

/**
 * @brief Returns the last (high watermark) offset for a given topic.
 * This assumes the topic has exactly one partition (partition 0).
 */
static inline int64_t getNumEventsInPartition(const nlohmann::json& config,
                                              const std::string& topic,
                                              int timeout_ms = 5000)
{
    char errstr[512];

    // Create a temporary Kafka handle (producer works fine)
    KafkaConf kconf{config["kafka"]};
    rd_kafka_conf_t *conf = kconf.dup();
    applyAwsAuthIfConfigured(conf, config);
    rd_kafka_t *rk = rd_kafka_new(RD_KAFKA_PRODUCER, conf, errstr, sizeof(errstr));
    if (!rk) {
        rd_kafka_conf_destroy(conf);
        throw diaspora::Exception{std::string("Failed to create Kafka handle: ") + errstr};
    }

    int64_t low, high;
    rd_kafka_resp_err_t err = rd_kafka_query_watermark_offsets(
        rk,
        topic.c_str(),
        0,  // partition 0 (assumed single-partition topic)
        &low,
        &high,
        timeout_ms
    );

    rd_kafka_destroy(rk);

    if (err != RD_KAFKA_RESP_ERR_NO_ERROR) {
        throw diaspora::Exception{std::string("Failed to query offsets: ") + rd_kafka_err2str(err)};
    }

    return high; // high watermark = last offset + 1
}


}

#endif
