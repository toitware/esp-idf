/*
 * SPDX-FileCopyrightText: 2025-2026 Espressif Systems (Shanghai) CO LTD
 *
 * SPDX-License-Identifier: Apache-2.0
 */
#include "hal/spi_slave_hal.h"
#include "hal/spi_ll.h"
#include "soc/soc_caps.h"

bool spi_slave_hal_usr_is_done(spi_slave_hal_context_t* hal)
{
    return spi_ll_usr_is_done(hal->hw);
}

void spi_slave_hal_user_start(const spi_slave_hal_context_t *hal)
{
    spi_ll_clear_int_stat(hal->hw); //clear int bit
    spi_ll_user_start(hal->hw);
}

void spi_slave_hal_hw_prepare_rx(spi_dev_t *hw)
{
    spi_ll_dma_rx_fifo_reset(hw);
    spi_ll_infifo_full_clr(hw);
    spi_ll_dma_rx_enable(hw, 1);
}

void spi_slave_hal_hw_prepare_tx(spi_dev_t *hw)
{
    spi_ll_dma_tx_fifo_reset(hw);
    spi_ll_outfifo_empty_clr(hw);
    spi_ll_dma_tx_enable(hw, 1);
}

void spi_slave_hal_hw_reset(spi_slave_hal_context_t *hal)
{
    spi_ll_slave_reset(hal->hw);
}

void spi_slave_hal_hw_fifo_reset(spi_slave_hal_context_t *hal, bool tx_rst, bool rx_rst)
{
    tx_rst ? spi_ll_cpu_tx_fifo_reset(hal->hw) : 0;
    rx_rst ? spi_ll_cpu_rx_fifo_reset(hal->hw) : 0;
}

void spi_slave_hal_push_tx_buffer(spi_slave_hal_context_t *hal)
{
    if (hal->tx_buffer) {
        spi_ll_write_buffer(hal->hw, hal->tx_buffer, hal->tx_bitlen);
    }
}

static uint32_t spi_slave_hal_rx_bitlen(const spi_slave_hal_context_t *hal)
{
    uint32_t max_bitlen = (hal->rx_bitlen > hal->tx_bitlen) ? hal->rx_bitlen : hal->tx_bitlen;
#if SPI_LL_SLAVE_NEEDS_RESET_WORKAROUND
    // At the configured RX limit, classic ESP32 DMA drops the final word.
    // Keep the hardware limit one word beyond the receive capacity. The DMA
    // descriptors still bound writes to the caller's original buffer.
    if (hal->use_dma && hal->rx_buffer && max_bitlen <= SPI_LL_DMA_MAX_BIT_LEN - 32) {
        max_bitlen += 32;
    }
#endif
    return max_bitlen;
}

void spi_slave_hal_set_trans_bitlen(spi_slave_hal_context_t *hal)
{
    // As full-duplex transaction, register need config to max length to ensure both TX and RX can be transferred
    uint32_t max_bitlen = (hal->rx_bitlen > hal->tx_bitlen) ? hal->rx_bitlen : hal->tx_bitlen;
    spi_ll_slave_set_rx_bitlen(hal->hw, spi_slave_hal_rx_bitlen(hal));
    spi_ll_slave_set_tx_bitlen(hal->hw, max_bitlen);
}

void spi_slave_hal_enable_data_line(spi_slave_hal_context_t *hal)
{
    spi_ll_enable_mosi(hal->hw, (hal->rx_buffer != NULL));
    spi_ll_enable_miso(hal->hw, (hal->tx_buffer != NULL));
}

void spi_slave_hal_select_data_line_edges(spi_slave_hal_context_t *hal,
                                          bool receive_enabled,
                                          bool transmit_enabled)
{
#ifdef SPI_LL_SLAVE_MODE2_SINGLE_LINE_EDGE_FIX
    if (hal->mode == 2 && !hal->use_dma) {
        // Coupling TX to the RX clock shifts a single active data line by one
        // bit. Keep the mode-2 full-duplex edges, but use the DMA edge setting
        // when only one data line is connected.
        bool full_duplex = receive_enabled && transmit_enabled;
        spi_ll_slave_set_mode2_data_line_edges(hal->hw, full_duplex);
        spi_ll_apply_config(hal->hw);
    }
#else
    (void) hal;
    (void) receive_enabled;
    (void) transmit_enabled;
#endif
}

void spi_slave_hal_store_result(spi_slave_hal_context_t *hal)
{
    // At the hardware RX limit the counter reads limit - 1; otherwise it
    // reports the number of received bits. Apply this correction to the
    // programmed limit before clamping to the caller's receive capacity.
    hal->rcv_bitlen = spi_ll_slave_get_rcv_bitlen(hal->hw);
    uint32_t len_max = (hal->rx_bitlen > hal->tx_bitlen) ? hal->rx_bitlen : hal->tx_bitlen;
    uint32_t rx_bitlen = spi_slave_hal_rx_bitlen(hal);
    if (hal->rcv_bitlen == rx_bitlen - 1) {
        hal->rcv_bitlen++;
    }
    if (rx_bitlen != len_max && hal->rcv_bitlen > len_max) {
        hal->rcv_bitlen = len_max;
    }
    if (!hal->use_dma && hal->rx_buffer) {
        //Copy result out
        spi_ll_read_buffer(hal->hw, hal->rx_buffer, (hal->rcv_bitlen > hal->rx_bitlen) ? hal->rx_bitlen : hal->rcv_bitlen);
    }
}

uint32_t spi_slave_hal_get_rcv_bitlen(spi_slave_hal_context_t *hal)
{
    return hal->rcv_bitlen;
}

bool spi_slave_hal_dma_need_flush(const spi_slave_hal_context_t *hal)
{
#if SPI_LL_SLAVE_NEEDS_RESET_WORKAROUND
    if (!hal->use_dma || !hal->rx_buffer) {
        return false;
    }
    // In case CS goes high before the hardware limit, the transfer ends while the DMA channel still thinks it's going.
    // The end of this transfer then stays pending and ends the next one after its first word, so in that case we need to
    // flush the channel. There are two ways to detect it:
    // - A descriptor isn't given back: its owner is still set to DMA.
    // - All descriptors are full, but none of them is marked as the end. This happens for every transfer that fills the
    //   buffer exactly, as the hardware limit is one word above the size of the buffer (see spi_slave_hal_rx_bitlen).
    for (const spi_dma_desc_t *desc = hal->dmadesc_rx; desc; desc = desc->next) {
        if (desc->dw0.owner) {
            return true;
        }
        if (desc->dw0.suc_eof) {
            return false;
        }
    }
    return true;
#else
    return false;
#endif // SPI_LL_SLAVE_NEEDS_RESET_WORKAROUND
}

#if SPI_LL_SLAVE_NEEDS_RESET_WORKAROUND
void spi_slave_hal_dma_flush_rx(const spi_slave_hal_context_t *hal)
{
    // The resets of a single channel (in_rst, ahbm_rst, ahbm_fifo_rst, the reset of the SPI host) keep the pending end.
    // The reset of the DMA removes it, but it also resets the channel of the other SPI host, which may be waiting for
    // its master for any time. So let the DMA finish: if the host receives a single word as a master, the pending end
    // and the end of this word both go to the descriptor below. The DMA may write one word.
    static uint32_t dummy_word;
    spi_dma_desc_t *desc = hal->dmadesc_rx;
    desc->dw0.size = sizeof(dummy_word);
    desc->dw0.length = 0;
    desc->dw0.suc_eof = 0;
    desc->dw0.owner = 1;
    desc->buffer = &dummy_word;
    desc->next = NULL;
    spi_ll_slave_receive_dummy_word(hal->hw, (lldesc_t *)desc);
}
#endif // SPI_LL_SLAVE_NEEDS_RESET_WORKAROUND

#if SOC_SPI_SUPPORT_SLAVE_HD_VER2
bool spi_slave_hal_get_intr_status(spi_slave_hal_context_t *hal, uint32_t mask)
{
    return spi_ll_get_intr(hal->hw, mask);
}

void spi_slave_hal_clear_intr_status(spi_slave_hal_context_t *hal, uint32_t mask)
{
    spi_ll_clear_intr(hal->hw, mask);
}
#endif
