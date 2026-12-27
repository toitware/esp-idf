/*
 * SPDX-FileCopyrightText: 2021-2024 Espressif Systems (Shanghai) CO LTD
 *
 * SPDX-License-Identifier: Apache-2.0
 */
/*
 Tests for the spi_slave device driver
*/

#include <string.h>
#include "sdkconfig.h"
#include "unity.h"
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "test_utils.h"
#include "test_spi_utils.h"
#include "hal/spi_slave_hal.h"
#include "driver/spi_master.h"
#include "driver/spi_slave.h"
#include "driver/gpio.h"
#include "soc/gpio_sig_map.h"
#include "soc/spi_periph.h"
#include "esp_private/cache_utils.h"
#include "esp_private/spi_slave_internal.h"
#include "esp_log.h"
#include "esp_rom_gpio.h"
#include "esp_rom_sys.h"

#if (TEST_SPI_PERIPH_NUM >= 2)
//These will only be enabled on chips with 2 or more SPI peripherals

#ifndef CONFIG_SPIRAM
//This test should be removed once the timing test is merged.

static spi_device_handle_t spi;
static WORD_ALIGNED_ATTR uint8_t master_txbuf[320];
static WORD_ALIGNED_ATTR uint8_t master_rxbuf[320];
static WORD_ALIGNED_ATTR uint8_t slave_txbuf[320];
static WORD_ALIGNED_ATTR uint8_t slave_rxbuf[320];

static const uint8_t master_send[] = { 0x93, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0, 0xaa, 0xcc, 0xff, 0xee, 0x55, 0x77, 0x88, 0x43 };
static const uint8_t slave_send[] = { 0xaa, 0xdc, 0xba, 0x98, 0x76, 0x54, 0x32, 0x10, 0x13, 0x57, 0x9b, 0xdf, 0x24, 0x68, 0xac, 0xe0 };

static SemaphoreHandle_t s_slave_armed;

static IRAM_ATTR void slave_armed_callback(spi_slave_transaction_t *transaction)
{
    BaseType_t task_woken = pdFALSE;
    xSemaphoreGiveFromISR(s_slave_armed, &task_woken);
    if (task_woken == pdTRUE) {
        portYIELD_FROM_ISR();
    }
}

static void custom_setup(void)
{
    //Initialize buffers
    memset(master_txbuf, 0, sizeof(master_txbuf));
    memset(master_rxbuf, 0, sizeof(master_rxbuf));
    memset(slave_txbuf, 0, sizeof(slave_txbuf));
    memset(slave_rxbuf, 0, sizeof(slave_rxbuf));

    //Initialize SPI Master
    spi_bus_config_t buscfg = SPI_BUS_TEST_DEFAULT_CONFIG();
    buscfg.flags |= SPICOMMON_BUSFLAG_GPIO_PINS;
    spi_device_interface_config_t devcfg = {
        .clock_speed_hz = 4 * 1000 * 1000,      //currently only up to 4MHz for internal connect
        .mode = 0,                              //SPI mode 0
        .spics_io_num = PIN_NUM_CS,             //CS pin
        .queue_size = 7,                        //We want to be able to queue 7 transactions at a time
        .pre_cb = NULL,
        .cs_ena_posttrans = 5,
        .cs_ena_pretrans = 1,
    };
    //Initialize the SPI bus
    TEST_ESP_OK(spi_bus_initialize(TEST_SPI_HOST, &buscfg, SPI_DMA_CH_AUTO));
    //Attach the device to the SPI bus
    TEST_ESP_OK(spi_bus_add_device(TEST_SPI_HOST, &devcfg, &spi));

    //Configuration for the SPI slave interface
    spi_slave_interface_config_t slvcfg = SPI_SLAVE_TEST_DEFAULT_CONFIG();
    //Enable pull-ups on SPI lines so we don't detect rogue pulses when no master is connected.
    gpio_set_pull_mode(PIN_NUM_MOSI, GPIO_PULLUP_ONLY);
    gpio_set_pull_mode(PIN_NUM_CLK, GPIO_PULLUP_ONLY);
    gpio_set_pull_mode(PIN_NUM_CS, GPIO_PULLUP_ONLY);
    //Initialize SPI slave interface
    TEST_ESP_OK(spi_slave_initialize(TEST_SLAVE_HOST, &buscfg, &slvcfg, SPI_DMA_CH_AUTO));

    //Do internal connections
    same_pin_func_sel(buscfg, devcfg, 0);
}

static void custom_teardown(void)
{
    TEST_ESP_OK(spi_slave_free(TEST_SLAVE_HOST));
    TEST_ESP_OK(spi_bus_remove_device(spi));
    TEST_ESP_OK(spi_bus_free(TEST_SPI_HOST));
}

TEST_CASE("test fullduplex slave with only RX direction", "[spi]")
{
    custom_setup();

    memcpy(master_txbuf, master_send, sizeof(master_send));

    for (int i = 0; i < 4; i ++) {
        //slave send
        spi_slave_transaction_t slave_t;
        spi_slave_transaction_t *out;
        memset(&slave_t, 0, sizeof(spi_slave_transaction_t));
        slave_t.length = 8 * 32;
        slave_t.tx_buffer = NULL;
        slave_t.rx_buffer = slave_rxbuf;
        slave_t.flags |= SPI_SLAVE_TRANS_DMA_BUFFER_ALIGN_AUTO;

        // Colorize RX buffer with known pattern
        memset(slave_rxbuf, 0x66, sizeof(slave_rxbuf));

        TEST_ESP_OK(spi_slave_queue_trans(TEST_SLAVE_HOST, &slave_t, portMAX_DELAY));

        //send
        spi_transaction_t t = {};
        t.length = 32 * (i + 1);
        if (t.length != 0) {
            t.tx_buffer = master_txbuf;
            t.rx_buffer = NULL;
        }
        spi_device_transmit(spi, (spi_transaction_t *)&t);

        //wait for end
        TEST_ESP_OK(spi_slave_get_trans_result(TEST_SLAVE_HOST, &out, portMAX_DELAY));

        //show result
        ESP_LOGI(SLAVE_TAG, "trans_len: %d", slave_t.trans_len);
        ESP_LOG_BUFFER_HEX("master tx", t.tx_buffer, t.length / 8);
        ESP_LOG_BUFFER_HEX("slave rx", slave_t.rx_buffer, (slave_t.trans_len + 7) / 8);

        TEST_ASSERT_EQUAL_HEX8_ARRAY(t.tx_buffer, slave_t.rx_buffer, t.length / 8);
        TEST_ASSERT_EQUAL(t.length, slave_t.trans_len);
    }

    custom_teardown();

    ESP_LOGI(SLAVE_TAG, "test passed.");
}

#define TEST_SLV_RX_BUF_LEN     15
TEST_CASE("Test slave rx no_dma overwrite when length below/over config", "[spi]")
{
    spi_bus_config_t buscfg = SPI_BUS_TEST_DEFAULT_CONFIG();
    buscfg.flags |= SPICOMMON_BUSFLAG_GPIO_PINS;
    TEST_ESP_OK(spi_bus_initialize(TEST_SPI_HOST, &buscfg, SPI_DMA_DISABLED));
    spi_device_handle_t spidev0;
    spi_device_interface_config_t devcfg = SPI_DEVICE_TEST_DEFAULT_CONFIG();
    TEST_ESP_OK(spi_bus_add_device(TEST_SPI_HOST, &devcfg, &spidev0));

    spi_slave_interface_config_t slvcfg = SPI_SLAVE_TEST_DEFAULT_CONFIG();
    TEST_ESP_OK(spi_slave_initialize(TEST_SLAVE_HOST, &buscfg, &slvcfg, SPI_DMA_DISABLED));

    //initialize master and slave on the same pins break some of the output configs, fix them
    same_pin_func_sel(buscfg, devcfg, 0);

    uint8_t master_tx[TEST_SLV_RX_BUF_LEN], slave_rx[TEST_SLV_RX_BUF_LEN];
    for (uint8_t i = 0; i < TEST_SLV_RX_BUF_LEN; i++) {
        master_tx[i] = TEST_SLV_RX_BUF_LEN - i;
        slave_rx[i] = 100;
    }

    //------------------------------ trans_len < config_len ------------------------------
    printf("Testing trans_len < config_len:\n");
    spi_slave_transaction_t *slave_out, slave_tans = {
        .length = 8 * TEST_SLV_RX_BUF_LEN,
        .rx_buffer = slave_rx,
    };
    TEST_ESP_OK(spi_slave_queue_trans(TEST_SLAVE_HOST, &slave_tans, portMAX_DELAY));

    spi_transaction_t master_tans = {
        .length = 8 * 7,
        .tx_buffer = master_tx,
    };
    spi_device_polling_transmit(spidev0, &master_tans);

    TEST_ESP_OK(spi_slave_get_trans_result(TEST_SLAVE_HOST, &slave_out, portMAX_DELAY));

    ESP_LOGI(SLAVE_TAG, "trans_len: %d, config_len %d", slave_tans.trans_len / 8, slave_tans.length / 8);
    ESP_LOG_BUFFER_HEX("master tx", master_tans.tx_buffer, master_tans.length / 8);
    ESP_LOG_BUFFER_HEX("slave  rx", slave_tans.rx_buffer, TEST_SLV_RX_BUF_LEN);

    TEST_ASSERT_EQUAL(master_tans.length, slave_tans.trans_len);
    for (uint8_t i = slave_tans.trans_len; i < slave_tans.length; i += 8) {
        TEST_ASSERT_EQUAL(slave_rx[i / 8], 100);
    }

    //------------------------------ trans_len > config_len ------------------------------
    printf("Testing trans_len > config_len:\n");
    slave_tans.length = 8 * 9;
    TEST_ESP_OK(spi_slave_queue_trans(TEST_SLAVE_HOST, &slave_tans, portMAX_DELAY));

    master_tans.length = 8 * 11,
    spi_device_polling_transmit(spidev0, &master_tans);

    TEST_ESP_OK(spi_slave_get_trans_result(TEST_SLAVE_HOST, &slave_out, portMAX_DELAY));

    ESP_LOGI(SLAVE_TAG, "trans_len: %d, config_len %d", master_tans.length / 8, slave_tans.trans_len / 8);
    ESP_LOG_BUFFER_HEX("master tx", master_tans.tx_buffer, master_tans.length / 8);
    ESP_LOG_BUFFER_HEX("slave  rx", slave_tans.rx_buffer, TEST_SLV_RX_BUF_LEN);

#if !CONFIG_IDF_TARGET_ESP32    // esp32 already hardware limited trans_len <= config_len
    TEST_ASSERT_EQUAL(master_tans.length, slave_tans.trans_len);
#endif
    for (uint8_t i = slave_tans.length; i < TEST_SLV_RX_BUF_LEN * 8; i += 8) {
        TEST_ASSERT_EQUAL(slave_rx[i / 8], 100);
    }

    TEST_ESP_OK(spi_slave_free(TEST_SLAVE_HOST));
    TEST_ESP_OK(spi_bus_remove_device(spidev0));
    TEST_ESP_OK(spi_bus_free(TEST_SPI_HOST));
}

TEST_CASE("test fullduplex slave with only TX direction", "[spi]")
{
    custom_setup();

    memcpy(slave_txbuf, slave_send, sizeof(slave_send));

    for (int i = 0; i < 4; i ++) {
        //slave send
        spi_slave_transaction_t slave_t;
        spi_slave_transaction_t *out;
        memset(&slave_t, 0, sizeof(spi_slave_transaction_t));
        slave_t.length = 8 * 32;
        slave_t.tx_buffer = slave_txbuf;
        slave_t.rx_buffer = NULL;
        slave_t.flags |= SPI_SLAVE_TRANS_DMA_BUFFER_ALIGN_AUTO;

        // Colorize RX buffer with known pattern
        memset(master_rxbuf, 0x66, sizeof(master_rxbuf));

        TEST_ESP_OK(spi_slave_queue_trans(TEST_SLAVE_HOST, &slave_t, portMAX_DELAY));

        //send
        spi_transaction_t t = {};
        t.length = 32 * (i + 1);
        if (t.length != 0) {
            t.tx_buffer = NULL;
            t.rx_buffer = master_rxbuf;
        }
        spi_device_transmit(spi, (spi_transaction_t *)&t);

        //wait for end
        TEST_ESP_OK(spi_slave_get_trans_result(TEST_SLAVE_HOST, &out, portMAX_DELAY));

        //show result
        ESP_LOGI(SLAVE_TAG, "trans_len: %d", slave_t.trans_len);
        ESP_LOG_BUFFER_HEX("master rx", t.rx_buffer, t.length / 8);
        ESP_LOG_BUFFER_HEX("slave tx", slave_t.tx_buffer, (slave_t.trans_len + 7) / 8);

        TEST_ASSERT_EQUAL_HEX8_ARRAY(slave_t.tx_buffer, t.rx_buffer, t.length / 8);
        TEST_ASSERT_EQUAL(t.length, slave_t.trans_len);
    }

    custom_teardown();

    ESP_LOGI(SLAVE_TAG, "test passed.");
}

TEST_CASE("test slave send unaligned", "[spi]")
{
    custom_setup();

    memcpy(master_txbuf, master_send, sizeof(master_send));
    memcpy(slave_txbuf, slave_send, sizeof(slave_send));

    for (int i = 0; i < 4; i ++) {
        //slave send
        spi_slave_transaction_t slave_t;
        spi_slave_transaction_t *out;
        memset(&slave_t, 0, sizeof(spi_slave_transaction_t));
        slave_t.length = 8 * 32;
        slave_t.tx_buffer = slave_txbuf + i;
        slave_t.rx_buffer = slave_rxbuf;
        slave_t.flags |= SPI_SLAVE_TRANS_DMA_BUFFER_ALIGN_AUTO;

        // Colorize RX buffers with known pattern
        memset(master_rxbuf, 0x66, sizeof(master_rxbuf));
        memset(slave_rxbuf, 0x66, sizeof(slave_rxbuf));

        TEST_ESP_OK(spi_slave_queue_trans(TEST_SLAVE_HOST, &slave_t, portMAX_DELAY));

        //send
        spi_transaction_t t = {};
        t.length = 32 * (i + 1);
        if (t.length != 0) {
            t.tx_buffer = master_txbuf + i;
            t.rx_buffer = master_rxbuf + i;
        }
        spi_device_transmit(spi, (spi_transaction_t *)&t);

        //wait for end
        TEST_ESP_OK(spi_slave_get_trans_result(TEST_SLAVE_HOST, &out, portMAX_DELAY));

        //show result
        ESP_LOGI(SLAVE_TAG, "trans_len: %d", slave_t.trans_len);
        ESP_LOG_BUFFER_HEX("master tx", t.tx_buffer, t.length / 8);
        ESP_LOG_BUFFER_HEX("master rx", t.rx_buffer, t.length / 8);
        ESP_LOG_BUFFER_HEX("slave tx", slave_t.tx_buffer, (slave_t.trans_len + 7) / 8);
        ESP_LOG_BUFFER_HEX("slave rx", slave_t.rx_buffer, (slave_t.trans_len + 7) / 8);

        TEST_ASSERT_EQUAL_HEX8_ARRAY(t.tx_buffer, slave_t.rx_buffer, t.length / 8);
        TEST_ASSERT_EQUAL_HEX8_ARRAY(slave_t.tx_buffer, t.rx_buffer, t.length / 8);
        TEST_ASSERT_EQUAL(t.length, slave_t.trans_len);
    }

    custom_teardown();

    ESP_LOGI(SLAVE_TAG, "test passed.");
}

static void test_slave_abort_and_reuse(spi_dma_chan_t dma_channel)
{
    spi_bus_config_t bus_config = SPI_BUS_TEST_DEFAULT_CONFIG();
    bus_config.flags |= SPICOMMON_BUSFLAG_GPIO_PINS;
    spi_device_interface_config_t device_config = {
        .clock_speed_hz = 4 * 1000 * 1000,
        .mode = 0,
        .spics_io_num = PIN_NUM_CS,
        .queue_size = 1,
    };
    spi_slave_interface_config_t slave_config = SPI_SLAVE_TEST_DEFAULT_CONFIG();
    slave_config.queue_size = 1;
    slave_config.post_setup_cb = slave_armed_callback;

    s_slave_armed = xSemaphoreCreateBinary();
    TEST_ASSERT_NOT_NULL(s_slave_armed);
    TEST_ESP_OK(spi_bus_initialize(TEST_SPI_HOST, &bus_config, dma_channel));
    TEST_ESP_OK(spi_bus_add_device(TEST_SPI_HOST, &device_config, &spi));
    TEST_ESP_OK(spi_slave_initialize(TEST_SLAVE_HOST, &bus_config, &slave_config, dma_channel));
    same_pin_func_sel(bus_config, device_config, 0);

    WORD_ALIGNED_ATTR uint8_t tx_data[16];
    WORD_ALIGNED_ATTR uint8_t rx_data[16];
    for (size_t i = 0; i < sizeof(tx_data); i++) {
        tx_data[i] = (uint8_t)(0x80 + i);
        rx_data[i] = 0;
    }
    spi_slave_transaction_t slave_transaction = {
        .length = sizeof(tx_data) * 8,
        .rx_buffer = rx_data,
    };
    if (dma_channel != SPI_DMA_DISABLED) {
        slave_transaction.flags = SPI_SLAVE_TRANS_DMA_BUFFER_ALIGN_AUTO;
    }

    TEST_ESP_OK(spi_slave_queue_trans(TEST_SLAVE_HOST, &slave_transaction, portMAX_DELAY));
    TEST_ASSERT_EQUAL(pdTRUE, xSemaphoreTake(s_slave_armed, pdMS_TO_TICKS(1000)));
    TEST_ESP_ERR(ESP_ERR_INVALID_STATE, spi_slave_free(TEST_SLAVE_HOST));
    TEST_ESP_OK(spi_slave_abort_transaction(TEST_SLAVE_HOST, &slave_transaction));

    spi_slave_transaction_t *completed = NULL;
    TEST_ESP_OK(spi_slave_get_trans_result(TEST_SLAVE_HOST, &completed, pdMS_TO_TICKS(1000)));
    TEST_ASSERT_EQUAL_PTR(&slave_transaction, completed);
    TEST_ASSERT_EQUAL(0, slave_transaction.trans_len);

    memset(rx_data, 0, sizeof(rx_data));
    slave_transaction.trans_len = 0;
    TEST_ESP_OK(spi_slave_queue_trans(TEST_SLAVE_HOST, &slave_transaction, portMAX_DELAY));
    TEST_ASSERT_EQUAL(pdTRUE, xSemaphoreTake(s_slave_armed, pdMS_TO_TICKS(1000)));

    spi_transaction_t master_transaction = {
        .length = sizeof(tx_data) * 8,
        .tx_buffer = tx_data,
    };
    TEST_ESP_OK(spi_device_transmit(spi, &master_transaction));
    TEST_ESP_OK(spi_slave_get_trans_result(TEST_SLAVE_HOST, &completed, pdMS_TO_TICKS(1000)));
    TEST_ASSERT_EQUAL_PTR(&slave_transaction, completed);
    TEST_ASSERT_EQUAL(sizeof(tx_data) * 8, slave_transaction.trans_len);
    TEST_ASSERT_EQUAL_HEX8_ARRAY(tx_data, rx_data, sizeof(tx_data));

    TEST_ESP_OK(spi_slave_free(TEST_SLAVE_HOST));
    TEST_ESP_OK(spi_bus_remove_device(spi));
    TEST_ESP_OK(spi_bus_free(TEST_SPI_HOST));
    vSemaphoreDelete(s_slave_armed);
    s_slave_armed = NULL;
}

TEST_CASE("SPI slave abort retires transaction and permits reuse", "[spi]")
{
    test_slave_abort_and_reuse(SPI_DMA_DISABLED);
    test_slave_abort_and_reuse(SPI_DMA_CH_AUTO);
}

#if CONFIG_IDF_TARGET_ESP32
TEST_CASE("SPI slave DMA flush only depends on the descriptors of the transfer", "[spi]")
{
    // The descriptors of the driver are an array without an end mark. Whatever is behind the
    // descriptors of the transfer must not matter.
    spi_dma_desc_t desc[3];
    uint32_t buffer[2];
    spi_slave_hal_context_t hal = {
        .dmadesc_rx = desc,
        .dmadesc_n = 2,
        .use_dma = 1,
        .rx_buffer = buffer,
    };
    for (int behind_owner = 0; behind_owner < 2; behind_owner++) {
        for (int count = 1; count <= 2; count++) {
            memset(desc, 0, sizeof(desc));
            for (int i = 0; i < count - 1; i++) {
                desc[i].next = &desc[i + 1];
            }
            for (int i = count; i < 3; i++) {
                desc[i].dw0.owner = behind_owner;
                desc[i].dw0.suc_eof = !behind_owner;
            }
            // All descriptors are full, and the end of the transfer is still pending.
            TEST_ASSERT_TRUE(spi_slave_hal_dma_need_flush(&hal));
            // The DMA has reached the end.
            desc[count - 1].dw0.suc_eof = 1;
            TEST_ASSERT_FALSE(spi_slave_hal_dma_need_flush(&hal));
            // The DMA still owns the last descriptor.
            desc[count - 1].dw0.owner = 1;
            TEST_ASSERT_TRUE(spi_slave_hal_dma_need_flush(&hal));
        }
    }
}

typedef struct {
    int mosi;
    int clk;
    int cs;
} test_slave_pins_t;

static void test_dma_slave_initialize(spi_host_device_t host, const test_slave_pins_t *pins)
{
    spi_bus_config_t bus_config = {
        .mosi_io_num = pins->mosi,
        .miso_io_num = -1,
        .sclk_io_num = pins->clk,
        .quadwp_io_num = -1,
        .quadhd_io_num = -1,
        .flags = SPICOMMON_BUSFLAG_GPIO_PINS,
    };
    spi_slave_interface_config_t slave_config = {
        .mode = 0,
        .spics_io_num = pins->cs,
        .queue_size = 1,
        .post_setup_cb = slave_armed_callback,
    };
    TEST_ESP_OK(spi_slave_initialize(host, &bus_config, &slave_config, SPI_DMA_CH_AUTO));

    // The test is the master, and drives the pins of the slave as GPIOs.
    const int outputs[] = {pins->mosi, pins->clk, pins->cs};
    for (int i = 0; i < 3; i++) {
        gpio_set_level(outputs[i], outputs[i] == pins->cs);
        gpio_set_direction(outputs[i], GPIO_MODE_INPUT_OUTPUT);
        esp_rom_gpio_connect_out_signal(outputs[i], SIG_GPIO_OUT_IDX, false, false);
    }
}

static void test_dma_slave_queue(spi_host_device_t host, spi_slave_transaction_t *transaction)
{
    memset(transaction->rx_buffer, 0xa5, transaction->length / 8);
    TEST_ESP_OK(spi_slave_queue_trans(host, transaction, portMAX_DELAY));
    TEST_ASSERT_EQUAL(pdTRUE, xSemaphoreTake(s_slave_armed, pdMS_TO_TICKS(1000)));
}

static void test_send_bits(const test_slave_pins_t *pins, const uint8_t *data, int bits)
{
    gpio_set_level(pins->cs, 0);
    esp_rom_delay_us(2);
    for (int i = 0; i < bits; i++) {
        gpio_set_level(pins->mosi, (data[i / 8] >> (7 - i % 8)) & 1);
        gpio_set_level(pins->clk, 1);
        gpio_set_level(pins->clk, 0);
    }
    esp_rom_delay_us(2);
    gpio_set_level(pins->cs, 1);
}

TEST_CASE("SPI slave with DMA doesn't wait for another slave that is waiting", "[spi]")
{
    const test_slave_pins_t pins = {.mosi = PIN_NUM_MOSI, .clk = PIN_NUM_CLK, .cs = PIN_NUM_CS};
    const test_slave_pins_t waiting_pins = {.mosi = 25, .clk = 26, .cs = 4};
    WORD_ALIGNED_ATTR uint8_t rx_data[16];
    WORD_ALIGNED_ATTR uint8_t waiting_rx_data[16];
    uint8_t tx_data[16];
    spi_slave_transaction_t transaction = {.length = 16 * 8, .rx_buffer = rx_data};
    spi_slave_transaction_t waiting_transaction = {.length = 16 * 8, .rx_buffer = waiting_rx_data};
    spi_slave_transaction_t *completed;
    s_slave_armed = xSemaphoreCreateBinary();
    TEST_ASSERT_NOT_NULL(s_slave_armed);
    test_dma_slave_initialize(TEST_SLAVE_HOST, &pins);
    test_dma_slave_initialize(TEST_SPI_HOST, &waiting_pins);

    test_dma_slave_queue(TEST_SPI_HOST, &waiting_transaction);
    // Full, short, and aborted transactions all leave something in the DMA.
    const int bits[] = {128, 64, 40, 0};
    for (int n = 0; n < 200; n++) {
        for (int i = 0; i < sizeof(tx_data); i++) {
            tx_data[i] = n * 31 + i * 7 + 1;
        }
        test_dma_slave_queue(TEST_SLAVE_HOST, &transaction);
        int sent = bits[n % 4];
        if (sent != 0) {
            test_send_bits(&pins, tx_data, sent);
        } else {
            TEST_ESP_OK(spi_slave_abort_transaction(TEST_SLAVE_HOST, &transaction));
        }
        TEST_ESP_OK(spi_slave_get_trans_result(TEST_SLAVE_HOST, &completed, pdMS_TO_TICKS(1000)));
        TEST_ASSERT_EQUAL(sent, transaction.trans_len);
        // The DMA only writes complete words, and the rest of the buffer isn't touched.
        size_t complete_bytes = sent / 32 * 4;
        if (complete_bytes != 0) {
            TEST_ASSERT_EQUAL_HEX8_ARRAY(tx_data, rx_data, complete_bytes);
        }
        for (size_t i = complete_bytes; i < sizeof(rx_data); i++) {
            TEST_ASSERT_EQUAL_HEX8(0xa5, rx_data[i]);
        }
    }

    // The slave that was waiting all the time still receives its data.
    test_send_bits(&waiting_pins, tx_data, 128);
    TEST_ESP_OK(spi_slave_get_trans_result(TEST_SPI_HOST, &completed, pdMS_TO_TICKS(1000)));
    TEST_ASSERT_EQUAL(128, waiting_transaction.trans_len);
    TEST_ASSERT_EQUAL_HEX8_ARRAY(tx_data, waiting_rx_data, sizeof(tx_data));

    TEST_ESP_OK(spi_slave_free(TEST_SLAVE_HOST));
    TEST_ESP_OK(spi_slave_free(TEST_SPI_HOST));
    vSemaphoreDelete(s_slave_armed);
    s_slave_armed = NULL;
}

static volatile bool s_stop_aborting;

static void abort_task(void *arg)
{
    static WORD_ALIGNED_ATTR uint8_t rx_data[16];
    spi_slave_transaction_t transaction = {.length = sizeof(rx_data) * 8, .rx_buffer = rx_data};
    spi_slave_transaction_t *completed;
    while (!s_stop_aborting) {
        test_dma_slave_queue(TEST_SLAVE_HOST, &transaction);
        TEST_ESP_OK(spi_slave_abort_transaction(TEST_SLAVE_HOST, &transaction));
        TEST_ESP_OK(spi_slave_get_trans_result(TEST_SLAVE_HOST, &completed, pdMS_TO_TICKS(1000)));
    }
    xSemaphoreGive((SemaphoreHandle_t)arg);
    vTaskDelete(NULL);
}

TEST_CASE("SPI slave with DMA doesn't disturb a master with DMA", "[spi]")
{
    const test_slave_pins_t pins = {.mosi = 25, .clk = 26, .cs = 4};
    const size_t size = 4000;
    uint8_t *tx_data = heap_caps_malloc(size, MALLOC_CAP_DMA);
    uint8_t *rx_data = heap_caps_malloc(size, MALLOC_CAP_DMA);
    TEST_ASSERT_NOT_NULL(tx_data);
    TEST_ASSERT_NOT_NULL(rx_data);
    s_slave_armed = xSemaphoreCreateBinary();
    TEST_ASSERT_NOT_NULL(s_slave_armed);
    SemaphoreHandle_t stopped = xSemaphoreCreateBinary();
    TEST_ASSERT_NOT_NULL(stopped);

    // The master receives what it sends.
    spi_bus_config_t bus_config = {
        .mosi_io_num = PIN_NUM_MOSI,
        .miso_io_num = PIN_NUM_MOSI,
        .sclk_io_num = PIN_NUM_CLK,
        .quadwp_io_num = -1,
        .quadhd_io_num = -1,
        .flags = SPICOMMON_BUSFLAG_GPIO_PINS,
    };
    spi_device_interface_config_t device_config = {
        .clock_speed_hz = 8 * 1000 * 1000,
        .spics_io_num = -1,
        .queue_size = 1,
    };
    TEST_ESP_OK(spi_bus_initialize(TEST_SPI_HOST, &bus_config, SPI_DMA_CH_AUTO));
    TEST_ESP_OK(spi_bus_add_device(TEST_SPI_HOST, &device_config, &spi));
    gpio_set_direction(PIN_NUM_MOSI, GPIO_MODE_INPUT_OUTPUT);
    esp_rom_gpio_connect_out_signal(PIN_NUM_MOSI, spi_periph_signal[TEST_SPI_HOST].spid_out, false, false);
    esp_rom_gpio_connect_in_signal(PIN_NUM_MOSI, spi_periph_signal[TEST_SPI_HOST].spiq_in, false);
    test_dma_slave_initialize(TEST_SLAVE_HOST, &pins);

    s_stop_aborting = false;
    TEST_ASSERT_EQUAL(pdPASS, xTaskCreate(abort_task, "abort", 4096, stopped, uxTaskPriorityGet(NULL), NULL));
    int wrong = 0;
    for (int n = 0; n < 200; n++) {
        for (size_t i = 0; i < size; i++) {
            tx_data[i] = n * 31 + i * 7 + i / 251;
        }
        memset(rx_data, 0, size);
        spi_transaction_t transaction = {.length = size * 8, .tx_buffer = tx_data, .rx_buffer = rx_data};
        TEST_ESP_OK(spi_device_polling_transmit(spi, &transaction));
        wrong += memcmp(tx_data, rx_data, size) != 0;
    }
    s_stop_aborting = true;
    TEST_ASSERT_EQUAL(pdTRUE, xSemaphoreTake(stopped, pdMS_TO_TICKS(2000)));
    TEST_ASSERT_EQUAL(0, wrong);

    TEST_ESP_OK(spi_slave_free(TEST_SLAVE_HOST));
    TEST_ESP_OK(spi_bus_remove_device(spi));
    TEST_ESP_OK(spi_bus_free(TEST_SPI_HOST));
    vSemaphoreDelete(stopped);
    vSemaphoreDelete(s_slave_armed);
    s_slave_armed = NULL;
    free(tx_data);
    free(rx_data);
}

TEST_CASE("SPI slave DMA receives exactly full buffers", "[spi]")
{
    const size_t sizes[] = {4, 16, 4088, 4092, 4096, 4100, 4104, 8192};
    const int extra_bits[] = {0, -32, -1, 1, 32};
    const size_t maximum = 8192;
    uint8_t *tx_data = heap_caps_malloc(maximum + 4, MALLOC_CAP_DMA);
    uint8_t *rx_data = heap_caps_malloc(maximum + 16, MALLOC_CAP_DMA);
    TEST_ASSERT_NOT_NULL(tx_data);
    TEST_ASSERT_NOT_NULL(rx_data);
    s_slave_armed = xSemaphoreCreateBinary();
    TEST_ASSERT_NOT_NULL(s_slave_armed);

    for (int mode = 0; mode < 4; mode++) {
        spi_bus_config_t bus_config = SPI_BUS_TEST_DEFAULT_CONFIG();
        bus_config.flags |= SPICOMMON_BUSFLAG_GPIO_PINS;
        bus_config.max_transfer_sz = maximum + 4;
        spi_device_interface_config_t device_config = {
            .clock_speed_hz = 1000 * 1000,
            .mode = mode,
            .spics_io_num = PIN_NUM_CS,
            .queue_size = 1,
            .cs_ena_pretrans = 1,
            .cs_ena_posttrans = 0,
        };
        spi_slave_interface_config_t slave_config = SPI_SLAVE_TEST_DEFAULT_CONFIG();
        slave_config.mode = mode;
        slave_config.queue_size = 1;
        slave_config.post_setup_cb = slave_armed_callback;
        TEST_ESP_OK(spi_bus_initialize(TEST_SPI_HOST, &bus_config, SPI_DMA_CH_AUTO));
        TEST_ESP_OK(spi_bus_add_device(TEST_SPI_HOST, &device_config, &spi));
        TEST_ESP_OK(spi_slave_initialize(TEST_SLAVE_HOST, &bus_config, &slave_config, SPI_DMA_CH_AUTO));
        same_pin_func_sel(bus_config, device_config, 0);

        for (size_t s = 0; s < sizeof(sizes) / sizeof(sizes[0]); s++) {
            size_t capacity = sizes[s];
            for (size_t b = 0; b < sizeof(extra_bits) / sizeof(extra_bits[0]); b++) {
                int wire_bits = capacity * 8 + extra_bits[b];
                if (wire_bits == 0) {
                    continue;
                }
                size_t received_bits = wire_bits < capacity * 8 ? wire_bits : capacity * 8;
                for (size_t i = 0; i < maximum + 4; i++) {
                    tx_data[i] = (uint8_t)(i * 73 + s * 7 + b * 11 + mode);
                }
                // Fresh contents are essential: stale data can hide the missing final word.
                memset(rx_data, 0xa5, maximum + 16);
                spi_slave_transaction_t slave_transaction = {
                    .length = capacity * 8,
                    .rx_buffer = rx_data,
                };
                spi_transaction_t master_transaction = {
                    .length = wire_bits,
                    .tx_buffer = tx_data,
                };
                ESP_LOGI(SLAVE_TAG, "exact RX mode=%d capacity=%u wire_bits=%d", mode, (unsigned)capacity, wire_bits);
                TEST_ESP_OK(spi_slave_queue_trans(TEST_SLAVE_HOST, &slave_transaction, portMAX_DELAY));
                TEST_ASSERT_EQUAL(pdTRUE, xSemaphoreTake(s_slave_armed, pdMS_TO_TICKS(1000)));
                TEST_ESP_OK(spi_device_transmit(spi, &master_transaction));
                spi_slave_transaction_t *completed = NULL;
                TEST_ESP_OK(spi_slave_get_trans_result(TEST_SLAVE_HOST, &completed, pdMS_TO_TICKS(1000)));
                TEST_ASSERT_EQUAL_PTR(&slave_transaction, completed);
                TEST_ASSERT_EQUAL(received_bits, slave_transaction.trans_len);
                // ESP32 DMA only guarantees complete four-byte words.
                size_t complete_bytes = received_bits / 32 * 4;
                if (complete_bytes) {
                    TEST_ASSERT_EQUAL_HEX8_ARRAY(tx_data, rx_data, complete_bytes);
                }
                for (size_t i = capacity; i < capacity + 16; i++) {
                    TEST_ASSERT_EQUAL_HEX8(0xa5, rx_data[i]);
                }
            }
        }
        TEST_ESP_OK(spi_slave_free(TEST_SLAVE_HOST));
        TEST_ESP_OK(spi_bus_remove_device(spi));
        TEST_ESP_OK(spi_bus_free(TEST_SPI_HOST));
    }
    vSemaphoreDelete(s_slave_armed);
    s_slave_armed = NULL;
    free(rx_data);
    free(tx_data);
}
#endif // CONFIG_IDF_TARGET_ESP32

#endif // !CONFIG_SPIRAM

#endif // #if (TEST_SPI_PERIPH_NUM >= 2)

#if (TEST_SPI_PERIPH_NUM == 1)
//These tests are for chips which only have 1 SPI controller
/********************************************************************************
 *      Test By Master & Slave (2 boards)
 *
 * Master (C3, C2, H2) && Slave (C3, C2, H2):
 *      PIN | Master     | Slave      |
 *      ----| ---------  | ---------  |
 *      CS  | 10         | 10         |
 *      CLK | 6          | 6          |
 *      MOSI| 7          | 7          |
 *      MISO| 2          | 2          |
 *      GND | GND        | GND        |
 *
 ********************************************************************************/
#define BUF_SIZE 320

static void unaligned_test_master(void)
{
    spi_bus_config_t buscfg = SPI_BUS_TEST_DEFAULT_CONFIG();
    TEST_ESP_OK(spi_bus_initialize(TEST_SPI_HOST, &buscfg, 0));

    spi_device_handle_t spi;
    spi_device_interface_config_t devcfg = SPI_DEVICE_TEST_DEFAULT_CONFIG();
    devcfg.clock_speed_hz = 4 * 1000 * 1000;
    devcfg.queue_size = 7;
    TEST_ESP_OK(spi_bus_add_device(TEST_SPI_HOST, &devcfg, &spi));

    unity_send_signal("Master ready");

    uint8_t *master_send_buf = heap_caps_malloc(BUF_SIZE, MALLOC_CAP_DMA);
    uint8_t *master_recv_buf = heap_caps_calloc(BUF_SIZE, 1, MALLOC_CAP_DMA);
    //This buffer is used for 2-board test and should be assigned totally the same as the ``test_slave_loop`` does.
    uint8_t *slave_send_buf = heap_caps_malloc(BUF_SIZE, MALLOC_CAP_DMA);
    srand(199);
    for (int i = 0; i < BUF_SIZE; i++) {
        master_send_buf[i] = rand();
    }
    srand(299);
    for (int i = 0; i < BUF_SIZE; i++) {
        slave_send_buf[i] = rand();
    }

    for (int i = 0; i < 4; i++) {
        uint32_t length_in_bytes = 4 * (i + 1);
        spi_transaction_t t = {
            .tx_buffer = master_send_buf + i,
            .rx_buffer = master_recv_buf,
            .length = length_in_bytes * 8,
        };

        vTaskDelay(50);
        unity_wait_for_signal("Slave ready");
        TEST_ESP_OK(spi_device_transmit(spi, (spi_transaction_t *)&t));

        //show result
        ESP_LOG_BUFFER_HEX("master tx:", master_send_buf + i, length_in_bytes);
        ESP_LOG_BUFFER_HEX("master rx:", master_recv_buf, length_in_bytes);
        TEST_ASSERT_EQUAL_HEX8_ARRAY(slave_send_buf + i, master_recv_buf, length_in_bytes);

        //clean
        memset(master_recv_buf, 0x00, BUF_SIZE);
    }

    free(master_send_buf);
    free(master_recv_buf);
    free(slave_send_buf);
    TEST_ESP_OK(spi_bus_remove_device(spi));
    TEST_ESP_OK(spi_bus_free(TEST_SPI_HOST));
}

static void unaligned_test_slave(void)
{
    unity_wait_for_signal("Master ready");
    spi_bus_config_t buscfg = SPI_BUS_TEST_DEFAULT_CONFIG();
    spi_slave_interface_config_t slvcfg = SPI_SLAVE_TEST_DEFAULT_CONFIG();
    TEST_ESP_OK(spi_slave_initialize(TEST_SPI_HOST, &buscfg, &slvcfg, SPI_DMA_CH_AUTO));

    uint8_t *slave_send_buf = heap_caps_malloc(BUF_SIZE, MALLOC_CAP_DMA);
    uint8_t *slave_recv_buf = heap_caps_calloc(BUF_SIZE, 1, MALLOC_CAP_DMA);
    //This buffer is used for 2-board test and should be assigned totally the same as the ``test_slave_loop`` does.
    uint8_t *master_send_buf = heap_caps_malloc(BUF_SIZE, MALLOC_CAP_DMA);
    srand(199);
    for (int i = 0; i < BUF_SIZE; i++) {
        master_send_buf[i] = rand();
    }
    srand(299);
    for (int i = 0; i < BUF_SIZE; i++) {
        slave_send_buf[i] = rand();
    }

    for (int i = 0; i < 4; i++) {
        uint32_t mst_length_in_bytes = 4 * (i + 1);
        spi_slave_transaction_t slave_t = {
            .tx_buffer = slave_send_buf + i,
            .rx_buffer = slave_recv_buf,
            .length = 32 * 8,
        };

        unity_send_signal("Slave ready");
        TEST_ESP_OK(spi_slave_transmit(TEST_SPI_HOST, &slave_t, portMAX_DELAY));

        //show result
        ESP_LOGI(SLAVE_TAG, "trans_len: %d", slave_t.trans_len);
        ESP_LOG_BUFFER_HEX("slave tx:", slave_send_buf + i, mst_length_in_bytes);
        ESP_LOG_BUFFER_HEX("slave rx:", slave_recv_buf, mst_length_in_bytes);

        TEST_ASSERT_EQUAL(mst_length_in_bytes * 8, slave_t.trans_len);
        TEST_ASSERT_EQUAL_HEX8_ARRAY(master_send_buf + i, slave_recv_buf, mst_length_in_bytes);

        //clean
        memset(slave_recv_buf, 0x00, BUF_SIZE);
    }

    free(slave_send_buf);
    free(slave_recv_buf);
    free(master_send_buf);
    TEST_ESP_OK(spi_slave_free(TEST_SPI_HOST));
}

TEST_CASE_MULTIPLE_DEVICES("SPI_Slave_Unaligned_Test", "[spi_ms][timeout=120]", unaligned_test_master, unaligned_test_slave);
#endif  //#if (TEST_SPI_PERIPH_NUM == 1)

#if CONFIG_SPI_SLAVE_ISR_IN_IRAM
#define TEST_IRAM_TRANS_NUM     8
#define TEST_TRANS_LEN          64
#define TEST_BUFFER_SZ          (TEST_IRAM_TRANS_NUM*TEST_TRANS_LEN)

static void test_slave_iram_master_normal(void)
{
    spi_bus_config_t buscfg = SPI_BUS_TEST_DEFAULT_CONFIG();
    TEST_ESP_OK(spi_bus_initialize(TEST_SPI_HOST, &buscfg, SPI_DMA_CH_AUTO));

    spi_device_handle_t dev_handle = {0};
    spi_device_interface_config_t devcfg = SPI_DEVICE_TEST_DEFAULT_CONFIG();
    TEST_ESP_OK(spi_bus_add_device(TEST_SPI_HOST, &devcfg, &dev_handle));

    uint8_t *master_send = heap_caps_malloc(TEST_BUFFER_SZ, MALLOC_CAP_DMA);
    uint8_t *master_recv = heap_caps_calloc(1, TEST_BUFFER_SZ, MALLOC_CAP_DMA);
    uint8_t *master_exp  = heap_caps_malloc(TEST_BUFFER_SZ, MALLOC_CAP_DEFAULT);
    test_fill_random_to_buffers_dualboard(1001, master_send, master_exp, TEST_BUFFER_SZ);
    spi_transaction_t trans_cfg = {
        .tx_buffer = master_send,
        .rx_buffer = master_recv,
        .user = master_exp,
        .length = TEST_TRANS_LEN * 8,
    };

    //first trans to trigger slave enter isr
    unity_send_signal("Master ready");
    unity_wait_for_signal("Slave ready");
    TEST_ESP_OK(spi_device_transmit(dev_handle, &trans_cfg));

    for (uint8_t cnt = 0; cnt < TEST_IRAM_TRANS_NUM; cnt ++) {
        trans_cfg.tx_buffer = master_send + TEST_TRANS_LEN * cnt;
        trans_cfg.rx_buffer = master_recv + TEST_TRANS_LEN * cnt;
        trans_cfg.user = master_exp + TEST_TRANS_LEN * cnt;
        unity_wait_for_signal("Slave ready");
        TEST_ESP_OK(spi_device_transmit(dev_handle, &trans_cfg));

        ESP_LOG_BUFFER_HEX("master tx", trans_cfg.tx_buffer, TEST_TRANS_LEN);
        ESP_LOG_BUFFER_HEX_LEVEL("master rx", trans_cfg.rx_buffer, TEST_TRANS_LEN, ESP_LOG_DEBUG);
        ESP_LOG_BUFFER_HEX_LEVEL("master exp", trans_cfg.user, TEST_TRANS_LEN, ESP_LOG_DEBUG);
        spitest_cmp_or_dump(trans_cfg.user, trans_cfg.rx_buffer, TEST_TRANS_LEN);
    }

    free(master_send);
    free(master_recv);
    free(master_exp);
    spi_bus_remove_device(dev_handle);
    spi_bus_free(TEST_SPI_HOST);
}

//------------------------------------test slave func-----------------------------------------
static IRAM_ATTR void ESP_LOG_BUFFER_HEX_ISR(const char *tag, const uint8_t *buff, const uint32_t byte_len)
{
    esp_rom_printf(DRAM_STR("%s: "), tag);
    for (uint16_t i = 0; i < byte_len; i++) {
        if (0 == i % 16) {
            esp_rom_printf(DRAM_STR("\n"));
        }
        esp_rom_printf(DRAM_STR("%02x "), buff[i]);
    }
    esp_rom_printf(DRAM_STR("\n"));
}

static uint32_t isr_iram_cnt;
static uint32_t iram_test_fail;
static IRAM_ATTR void test_slave_iram_post_trans_cbk(spi_slave_transaction_t *curr_trans)
{
    isr_iram_cnt ++;

    // first trans is the trigger trans with random data by master
    if (isr_iram_cnt > 1) {
        ESP_LOG_BUFFER_HEX_ISR(DRAM_STR("slave tx"), curr_trans->tx_buffer, curr_trans->trans_len / 8);
        if (memcmp(curr_trans->rx_buffer, curr_trans->user, curr_trans->trans_len / 8)) {
            ESP_LOG_BUFFER_HEX_ISR(DRAM_STR("slave rx"), curr_trans->rx_buffer, curr_trans->trans_len / 8);
            ESP_LOG_BUFFER_HEX_ISR(DRAM_STR("slave exp"), curr_trans->user, curr_trans->trans_len / 8);
            iram_test_fail = true;
        }
    }
    if (isr_iram_cnt <= TEST_IRAM_TRANS_NUM) {
        // str "Send signal: [Slave ready]!\n" used for CI to run test automatically
        // here use `esp_rom_printf` instead `unity_send_signal` because cache is disabled by test
        esp_rom_printf(DRAM_STR("Send signal: [Slave ready]!\n"));
    }
}

static IRAM_ATTR void test_slave_isr_iram(void)
{
    spi_bus_config_t bus_cfg = SPI_BUS_TEST_DEFAULT_CONFIG();
    bus_cfg.intr_flags |= ESP_INTR_FLAG_IRAM;
    spi_slave_interface_config_t slvcfg = SPI_SLAVE_TEST_DEFAULT_CONFIG();
    slvcfg.flags = SPI_SLAVE_NO_RETURN_RESULT;
    slvcfg.queue_size = 16;
    slvcfg.post_trans_cb = test_slave_iram_post_trans_cbk;
    TEST_ESP_OK(spi_slave_initialize(TEST_SPI_HOST, &bus_cfg, &slvcfg, SPI_DMA_CH_AUTO));

    uint8_t *slave_iram_send = heap_caps_aligned_alloc(64, TEST_BUFFER_SZ, MALLOC_CAP_DMA | MALLOC_CAP_INTERNAL);
    uint8_t *slave_iram_recv = heap_caps_aligned_alloc(64, TEST_BUFFER_SZ, MALLOC_CAP_DMA | MALLOC_CAP_INTERNAL);
    uint8_t *slave_iram_exp  = heap_caps_malloc(TEST_BUFFER_SZ, MALLOC_CAP_DEFAULT | MALLOC_CAP_INTERNAL);
    test_fill_random_to_buffers_dualboard(1001, slave_iram_exp, slave_iram_send, TEST_BUFFER_SZ);
    spi_slave_transaction_t trans_cfg[TEST_IRAM_TRANS_NUM] = {0};

    unity_wait_for_signal("Master ready");
    trans_cfg[0].tx_buffer = slave_iram_send;
    trans_cfg[0].rx_buffer = slave_iram_recv;
    trans_cfg[0].user = slave_iram_exp;
    trans_cfg[0].length = TEST_TRANS_LEN * 8;
    spi_slave_queue_trans(TEST_SPI_HOST, &trans_cfg[0], portMAX_DELAY);

    // mount several transaction first
    for (uint8_t i = 0; i < TEST_IRAM_TRANS_NUM; i++) {
        trans_cfg[i].tx_buffer = slave_iram_send + TEST_TRANS_LEN * i;
        trans_cfg[i].rx_buffer = slave_iram_recv + TEST_TRANS_LEN * i;
        trans_cfg[i].user = slave_iram_exp + TEST_TRANS_LEN * i;
        trans_cfg[i].length = TEST_TRANS_LEN * 8;
        spi_slave_queue_trans(TEST_SPI_HOST, &trans_cfg[i], portMAX_DELAY);
    }

    // disable cache then send signal `ready` to start transaction
    spi_flash_disable_interrupts_caches_and_other_cpu();
    esp_rom_printf(DRAM_STR("Send signal: [Slave ready]!\n"));
    while (isr_iram_cnt <= TEST_IRAM_TRANS_NUM) {
        esp_rom_delay_us(10);
    }
    spi_flash_enable_interrupts_caches_and_other_cpu();
    if (iram_test_fail) {
        TEST_FAIL();
    }

    free(slave_iram_send);
    free(slave_iram_recv);
    free(slave_iram_exp);
    spi_slave_free(TEST_SPI_HOST);
}
TEST_CASE_MULTIPLE_DEVICES("SPI_Slave: Test_ISR_IRAM_disable_cache", "[spi_ms]", test_slave_iram_master_normal, test_slave_isr_iram);

#if !SOC_CACHE_INTERNAL_MEM_VIA_L1CACHE //isr option is not supported in this condition
static uint32_t isr_trans_cnt, isr_trans_test_fail;
static IRAM_ATTR void test_trans_in_isr_post_trans_cbk(spi_slave_transaction_t *curr_trans)
{
    isr_trans_cnt ++;

    //first trans is the trigger trans with random data
    if (isr_trans_cnt > 1) {
        ESP_LOG_BUFFER_HEX_ISR(DRAM_STR("slave tx"), curr_trans->tx_buffer, curr_trans->trans_len / 8);

        if (memcmp(curr_trans->rx_buffer, curr_trans->user, curr_trans->trans_len / 8)) {
            ESP_LOG_BUFFER_HEX_ISR(DRAM_STR("slave rx"), curr_trans->rx_buffer, curr_trans->trans_len / 8);
            ESP_LOG_BUFFER_HEX_ISR(DRAM_STR("slave exp"), curr_trans->user, curr_trans->trans_len / 8);
            isr_trans_test_fail = true;
        }

        curr_trans->tx_buffer = (uint8_t *)curr_trans->tx_buffer + TEST_TRANS_LEN;
        curr_trans->rx_buffer = (uint8_t *)curr_trans->rx_buffer + TEST_TRANS_LEN;
        curr_trans->user = (uint8_t *)curr_trans->user + TEST_TRANS_LEN;
    }

    if (isr_trans_cnt <= TEST_IRAM_TRANS_NUM) {
        if (ESP_OK == spi_slave_queue_trans_isr(TEST_SPI_HOST, curr_trans)) {
            // use `esp_rom_printf` instead `unity_send_signal` because cache is disabled by test
            esp_rom_printf(DRAM_STR("Send signal: [Slave ready]!\n"));
        } else {
            esp_rom_printf(DRAM_STR("SPI Add trans in isr fail, Queue full\n"));
        }
    }
}

static IRAM_ATTR void spi_slave_trans_in_isr(void)
{
    spi_bus_config_t bus_cfg = SPI_BUS_TEST_DEFAULT_CONFIG();
    bus_cfg.intr_flags |= ESP_INTR_FLAG_IRAM;
    spi_slave_interface_config_t slvcfg = SPI_SLAVE_TEST_DEFAULT_CONFIG();
    slvcfg.flags = SPI_SLAVE_NO_RETURN_RESULT;
    slvcfg.queue_size = 16;
    slvcfg.post_trans_cb = test_trans_in_isr_post_trans_cbk;
    TEST_ESP_OK(spi_slave_initialize(TEST_SPI_HOST, &bus_cfg, &slvcfg, SPI_DMA_CH_AUTO));

    uint8_t *slave_isr_send = heap_caps_aligned_alloc(64, TEST_BUFFER_SZ, MALLOC_CAP_DMA | MALLOC_CAP_INTERNAL);
    uint8_t *slave_isr_recv = heap_caps_aligned_alloc(64, TEST_BUFFER_SZ, MALLOC_CAP_DMA | MALLOC_CAP_INTERNAL);
    uint8_t *slave_isr_exp  = heap_caps_malloc(TEST_BUFFER_SZ, MALLOC_CAP_DEFAULT | MALLOC_CAP_INTERNAL);
    test_fill_random_to_buffers_dualboard(1001, slave_isr_exp, slave_isr_send, TEST_BUFFER_SZ);
    spi_slave_transaction_t trans_cfg = {
        .tx_buffer = slave_isr_send,
        .rx_buffer = slave_isr_recv,
        .user = slave_isr_exp,
        .length = TEST_TRANS_LEN * 8,
    };

    unity_wait_for_signal("Master ready");
    //start a trans by normal API first to trigger spi isr
    spi_slave_queue_trans(TEST_SPI_HOST, &trans_cfg, portMAX_DELAY);
    spi_flash_disable_interrupts_caches_and_other_cpu();
    esp_rom_printf(DRAM_STR("Send signal: [Slave ready]!\n"));
    while (isr_trans_cnt <= TEST_IRAM_TRANS_NUM) {
        esp_rom_delay_us(10);
    }
    spi_flash_enable_interrupts_caches_and_other_cpu();
    if (isr_trans_test_fail) {
        TEST_FAIL();
    }

    free(slave_isr_send);
    free(slave_isr_recv);
    free(slave_isr_exp);
    spi_slave_free(TEST_SPI_HOST);
}
TEST_CASE_MULTIPLE_DEVICES("SPI_Slave: Test_Queue_Trans_in_ISR", "[spi_ms]", test_slave_iram_master_normal, spi_slave_trans_in_isr);

spi_slave_transaction_t dummy_trans[2];
static uint32_t queue_reset_isr_trans_cnt, test_queue_reset_isr_fail;
static IRAM_ATTR void test_queue_reset_in_isr_post_trans_cbk(spi_slave_transaction_t *curr_trans)
{
    queue_reset_isr_trans_cnt ++;

    //first trans is the trigger trans with random data
    if (queue_reset_isr_trans_cnt > 1) {
        ESP_LOG_BUFFER_HEX_ISR(DRAM_STR("slave tx"), curr_trans->tx_buffer, curr_trans->length / 8);

        if (memcmp(curr_trans->rx_buffer, curr_trans->user, curr_trans->length / 8)) {
            ESP_LOG_BUFFER_HEX_ISR(DRAM_STR("slave rx"), curr_trans->rx_buffer, curr_trans->length / 8);
            ESP_LOG_BUFFER_HEX_ISR(DRAM_STR("slave exp"), curr_trans->user, curr_trans->length / 8);
            test_queue_reset_isr_fail = true;
        }

        if (queue_reset_isr_trans_cnt > 4) {
            // add some confusing transactions
            spi_slave_queue_trans_isr(TEST_SPI_HOST, &dummy_trans[0]);
            ESP_LOG_BUFFER_HEX_ISR(DRAM_STR("Queue Hacked hahhhhh..."), dummy_trans[0].tx_buffer, dummy_trans[0].length / 8);
            spi_slave_queue_trans_isr(TEST_SPI_HOST, &dummy_trans[1]);
            ESP_LOG_BUFFER_HEX_ISR(DRAM_STR("Queue Hacked hahhhhh..."), dummy_trans[1].tx_buffer, dummy_trans[1].length / 8);
            if (ESP_OK == spi_slave_queue_reset_isr(TEST_SPI_HOST)) {
                esp_rom_printf(DRAM_STR("Queue reset done, continue\n"));
            }
        }

        curr_trans->tx_buffer = (uint8_t *)curr_trans->tx_buffer + TEST_TRANS_LEN;
        curr_trans->rx_buffer = (uint8_t *)curr_trans->rx_buffer + TEST_TRANS_LEN;
        curr_trans->user = (uint8_t *)curr_trans->user + TEST_TRANS_LEN;
    }

    if (queue_reset_isr_trans_cnt <= TEST_IRAM_TRANS_NUM) {
        if (ESP_OK == spi_slave_queue_trans_isr(TEST_SPI_HOST, curr_trans)) {
            // use `esp_rom_printf` instead `unity_send_signal` because cache is disabled by test
            esp_rom_printf(DRAM_STR("Send signal: [Slave ready]!\n"));
        } else {
            esp_rom_printf(DRAM_STR("SPI Add trans in isr fail, Queue full\n"));
        }
    }
}

static IRAM_ATTR void spi_queue_reset_in_isr(void)
{
    spi_bus_config_t bus_cfg = SPI_BUS_TEST_DEFAULT_CONFIG();
    bus_cfg.intr_flags |= ESP_INTR_FLAG_IRAM;
    spi_slave_interface_config_t slvcfg = SPI_SLAVE_TEST_DEFAULT_CONFIG();
    slvcfg.flags = SPI_SLAVE_NO_RETURN_RESULT;
    slvcfg.queue_size = 16;
    slvcfg.post_trans_cb = test_queue_reset_in_isr_post_trans_cbk;
    TEST_ESP_OK(spi_slave_initialize(TEST_SPI_HOST, &bus_cfg, &slvcfg, SPI_DMA_CH_AUTO));

    uint8_t *slave_isr_send = heap_caps_aligned_alloc(64, TEST_BUFFER_SZ, MALLOC_CAP_DMA | MALLOC_CAP_INTERNAL);
    uint8_t *slave_isr_recv = heap_caps_aligned_alloc(64, TEST_BUFFER_SZ, MALLOC_CAP_DMA | MALLOC_CAP_INTERNAL);
    uint8_t *dummy_data = heap_caps_aligned_alloc(64, 64 * 2, MALLOC_CAP_DMA | MALLOC_CAP_INTERNAL);
    uint8_t *slave_isr_exp  = heap_caps_malloc(TEST_BUFFER_SZ, MALLOC_CAP_DEFAULT | MALLOC_CAP_INTERNAL);
    test_fill_random_to_buffers_dualboard(1001, slave_isr_exp, slave_isr_send, TEST_BUFFER_SZ);
    test_fill_random_to_buffers_dualboard(1001, dummy_data, dummy_data + 64, 64);
    spi_slave_transaction_t trans_cfg = {
        .tx_buffer = slave_isr_send,
        .rx_buffer = slave_isr_recv,
        .user = slave_isr_exp,
        .length = TEST_TRANS_LEN * 8,
    };

    unity_wait_for_signal("Master ready");
    queue_reset_isr_trans_cnt = 0;
    test_queue_reset_isr_fail = 0;
    for (uint8_t i = 0; i < 2; i++) {
        dummy_trans[i].tx_buffer = dummy_data + i * 64;
        dummy_trans[i].rx_buffer = dummy_data + i * 64;
        dummy_trans[i].user = dummy_data + i * 64;
        dummy_trans[i].length = 64 * 8;
    }
    // start a trans by normal API first to trigger spi isr
    spi_slave_queue_trans(TEST_SPI_HOST, &trans_cfg, portMAX_DELAY);
    spi_flash_disable_interrupts_caches_and_other_cpu();
    esp_rom_printf(DRAM_STR("Send signal: [Slave ready]!\n"));
    while (queue_reset_isr_trans_cnt <= TEST_IRAM_TRANS_NUM) {
        esp_rom_delay_us(10);
    }
    spi_flash_enable_interrupts_caches_and_other_cpu();
    if (test_queue_reset_isr_fail) {
        TEST_FAIL();
    }

    free(slave_isr_send);
    free(slave_isr_recv);
    free(slave_isr_exp);
    spi_slave_free(TEST_SPI_HOST);
}
TEST_CASE_MULTIPLE_DEVICES("SPI_Slave: Test_Queue_Reset_in_ISR", "[spi_ms]", test_slave_iram_master_normal, spi_queue_reset_in_isr);
#endif  // SOC_CACHE_INTERNAL_MEM_VIA_L1CACHE
#endif  // CONFIG_SPI_SLAVE_ISR_IN_IRAM

#if (SOC_CPU_CORES_NUM > 1) && (!CONFIG_FREERTOS_UNICORE)

#define TEST_ISR_CNT    100
static void test_slave_isr_core_setup_cbk(spi_slave_transaction_t *curr_trans)
{
    *((int *)curr_trans->user) += esp_cpu_get_core_id();
}

TEST_CASE("test_slave_isr_pin_to_core", "[spi]")
{
    uint32_t slave_send;
    uint32_t slave_receive;
    uint32_t slave_expect;

    spi_bus_config_t buscfg = SPI_BUS_TEST_DEFAULT_CONFIG();
    spi_slave_interface_config_t slvcfg = SPI_SLAVE_TEST_DEFAULT_CONFIG();
    slvcfg.post_setup_cb = test_slave_isr_core_setup_cbk;

    spi_slave_transaction_t trans_cfg = {
        .tx_buffer = &slave_send,
        .rx_buffer = &slave_receive,
        .user = &slave_expect,
        .length = sizeof(uint32_t) * 8,
    };

    slave_expect = 0;
    for (int i = 0; i < TEST_ISR_CNT; i++) {
        TEST_ESP_OK(spi_slave_initialize(TEST_SPI_HOST, &buscfg, &slvcfg, SPI_DMA_DISABLED));
        TEST_ESP_OK(spi_slave_queue_trans(TEST_SPI_HOST, &trans_cfg, portMAX_DELAY));
        TEST_ESP_OK(spi_slave_free(TEST_SPI_HOST));
    }
    printf("Test Slave ISR Not Assign: %d : %ld\n", TEST_ISR_CNT, slave_expect);
    // by default the esp_intr_alloc is called on ESP_MAIN_TASK_AFFINITY_CPU0 now
    TEST_ASSERT_EQUAL_UINT32(0, slave_expect);

    //-------------------------------------CPU1---------------------------------------
    buscfg.isr_cpu_id = ESP_INTR_CPU_AFFINITY_1;

    slave_expect = 0;
    for (int i = 0; i < TEST_ISR_CNT; i++) {
        TEST_ESP_OK(spi_slave_initialize(TEST_SPI_HOST, &buscfg, &slvcfg, SPI_DMA_DISABLED));
        TEST_ESP_OK(spi_slave_queue_trans(TEST_SPI_HOST, &trans_cfg, portMAX_DELAY));
        vTaskDelay(1);  // Waiting ISR on core 1 to be done.
        TEST_ESP_OK(spi_slave_free(TEST_SPI_HOST));
    }
    printf("Test Slave ISR Assign CPU1: %d : %ld\n", TEST_ISR_CNT, slave_expect);
    TEST_ASSERT_EQUAL_UINT32(TEST_ISR_CNT, slave_expect);
}
#endif
