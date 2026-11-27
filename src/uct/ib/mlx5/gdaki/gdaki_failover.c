/**
 * Copyright (c) NVIDIA CORPORATION & AFFILIATES, 2026. ALL RIGHTS RESERVED.
 *
 * See file LICENSE for terms.
 */

#ifdef HAVE_CONFIG_H
#include "config.h"
#endif

#include "gdaki_failover.h"

#include <uct/cuda/base/cuda_util.h>

/* Size of the failover buffer, for small copies */
#define UCT_RC_GDAKI_FAILOVER_BUF_EXTRA 4096

ucs_status_t uct_rc_gdaki_iface_failover_init(uct_rc_gdaki_iface_t *iface)
{
    size_t buf_size = UCT_RC_GDAKI_FAILOVER_BUF_EXTRA;
    ucs_status_t status;
    CUstream stream;
    void *buf;

    if (iface->failover.stream != NULL) {
        return UCS_OK;
    }

    status = UCT_CUDADRV_FUNC_LOG_ERR(cuCtxPushCurrent(iface->cuda.ctx));
    if (status != UCS_OK) {
        return status;
    }

    status = UCT_CUDADRV_FUNC_LOG_ERR(
            cuStreamCreate(&stream, CU_STREAM_NON_BLOCKING));
    if (status != UCS_OK) {
        goto out_pop;
    }

    status = UCT_CUDADRV_FUNC_LOG_ERR(cuMemHostAlloc(&buf, buf_size, 0));
    if (status != UCS_OK) {
        (void)UCT_CUDADRV_FUNC_LOG_WARN(cuStreamDestroy(stream));
        goto out_pop;
    }

    iface->failover.stream   = stream;
    iface->failover.buf      = buf;
    iface->failover.buf_size = buf_size;

out_pop:
    (void)UCT_CUDADRV_FUNC_LOG_WARN(cuCtxPopCurrent(NULL));
    return status;
}

void uct_rc_gdaki_iface_failover_cleanup(uct_rc_gdaki_iface_t *iface)
{
    if (iface->failover.stream == NULL) {
        return;
    }

    if (UCT_CUDADRV_FUNC_LOG_WARN(cuCtxPushCurrent(iface->cuda.ctx)) !=
        UCS_OK) {
        return;
    }

    (void)UCT_CUDADRV_FUNC_LOG_WARN(cuMemFreeHost(iface->failover.buf));
    (void)UCT_CUDADRV_FUNC_LOG_WARN(cuStreamDestroy(iface->failover.stream));
    (void)UCT_CUDADRV_FUNC_LOG_WARN(cuCtxPopCurrent(NULL));
    iface->failover.stream = NULL;
}

/*
 * Copy between the failover buffer and device memory. Only an asynchronous
 * copy on a non-blocking stream is used, since anything else waits for the
 * running kernels, which wait for the failover.
 */
static ucs_status_t
uct_rc_gdaki_failover_copy(uct_rc_gdaki_iface_t *iface, int to_device,
                           CUdeviceptr dev_addr, void *host_addr,
                           size_t length)
{
    ucs_status_t status;

    status = UCT_CUDADRV_FUNC_LOG_ERR(cuCtxPushCurrent(iface->cuda.ctx));
    if (status != UCS_OK) {
        return status;
    }

    if (to_device) {
        status = UCT_CUDADRV_FUNC_LOG_ERR(
                cuMemcpyHtoDAsync(dev_addr, host_addr, length,
                                  iface->failover.stream));
    } else {
        status = UCT_CUDADRV_FUNC_LOG_ERR(
                cuMemcpyDtoHAsync(host_addr, dev_addr, length,
                                  iface->failover.stream));
    }

    if (status == UCS_OK) {
        status = UCT_CUDADRV_FUNC_LOG_ERR(
                cuStreamSynchronize(iface->failover.stream));
    }

    (void)UCT_CUDADRV_FUNC_LOG_WARN(cuCtxPopCurrent(NULL));
    return status;
}

/* Room for small copies in the failover buffer */
static void *uct_rc_gdaki_failover_scratch(uct_rc_gdaki_iface_t *iface)
{
    return UCS_PTR_BYTE_OFFSET(iface->failover.buf,
                               iface->failover.buf_size -
                               UCT_RC_GDAKI_FAILOVER_BUF_EXTRA);
}

static CUdeviceptr uct_rc_gdaki_ep_dev_qp_addr(uct_rc_gdaki_ep_t *ep,
                                               unsigned ch)
{
    return (CUdeviceptr)(ep->channel_block->gpu_ptr + UCT_GDAKI_DEV_EP_SIZE +
                         (ch * UCT_GDAKI_DEV_QP_SIZE));
}

static ucs_status_t
uct_rc_gdaki_failover_read_dev_qp(uct_rc_gdaki_iface_t *iface,
                                  uct_rc_gdaki_ep_t *ep, unsigned ch,
                                  uct_rc_gdaki_dev_qp_t **dev_qp_p)
{
    void *buf = uct_rc_gdaki_failover_scratch(iface);
    ucs_status_t status;

    status = uct_rc_gdaki_failover_copy(iface, 0,
                                        uct_rc_gdaki_ep_dev_qp_addr(ep, ch),
                                        buf, sizeof(uct_rc_gdaki_dev_qp_t));
    *dev_qp_p = buf;
    return status;
}

static ucs_status_t
uct_rc_gdaki_failover_write_dev_ep(uct_rc_gdaki_iface_t *iface,
                                   uct_rc_gdaki_ep_t *ep, size_t offset,
                                   uint8_t value)
{
    uint8_t *buf = uct_rc_gdaki_failover_scratch(iface);

    buf[0] = value;
    return uct_rc_gdaki_failover_copy(
            iface, 1, (CUdeviceptr)(ep->channel_block->gpu_ptr + offset), buf,
            1);
}

ucs_status_t uct_rc_gdaki_ep_failover_set_error(uct_rc_gdaki_iface_t *iface,
                                                uct_rc_gdaki_ep_t *ep)
{
    return uct_rc_gdaki_failover_write_dev_ep(
            iface, ep, ucs_offsetof(uct_rc_gdaki_dev_ep_t, error), 1);
}

static ucs_status_t
uct_rc_gdaki_failover_write_paused(uct_rc_gdaki_iface_t *iface,
                                   uct_rc_gdaki_ep_t *ep, uint8_t paused)
{
    return uct_rc_gdaki_failover_write_dev_ep(
            iface, ep, ucs_offsetof(uct_rc_gdaki_dev_ep_t, paused), paused);
}

ucs_status_t uct_rc_gdaki_ep_failover_pause(uct_ep_h tl_ep, void *rx_token,
                                            size_t *rx_token_length_p)
{
    uct_rc_gdaki_ep_t *ep       = ucs_derived_of(tl_ep, uct_rc_gdaki_ep_t);
    uct_rc_gdaki_iface_t *iface = ucs_derived_of(tl_ep->iface,
                                                 uct_rc_gdaki_iface_t);
    size_t length               = iface->num_channels * sizeof(uint32_t);
    char in[UCT_IB_MLX5DV_ST_SZ_BYTES(query_qp_in)]   = {};
    char out[UCT_IB_MLX5DV_ST_SZ_BYTES(query_qp_out)] = {};
    uct_rc_gdaki_dev_qp_t *dev_qp;
    ucs_status_t status;
    unsigned ch;

    if (!ep->failover || (*rx_token_length_p < length)) {
        return UCS_ERR_INVALID_PARAM;
    }

    /* New device operations wait from now on */
    if (!ep->paused) {
        if (ep->dev_ep_init) {
            status = uct_rc_gdaki_failover_write_paused(iface, ep, 1);
            if (status != UCS_OK) {
                return status;
            }
        }

        ep->paused = 1;
    }

    /* A QP in error does not send or receive, so its receive PSN is final */
    status = uct_rc_gdaki_ep_invalidate(tl_ep, NULL);
    if (status != UCS_OK) {
        return status;
    }

    /* The device must finish the WQEs it reserved, so the work queues are
     * final */
    if (ep->dev_ep_init) {
        for (ch = 0; ch < iface->num_channels; ++ch) {
            status = uct_rc_gdaki_failover_read_dev_qp(iface, ep, ch, &dev_qp);
            if (status != UCS_OK) {
                return status;
            }

            if (dev_qp->sq_rsvd_index != dev_qp->sq_ready_index) {
                return UCS_ERR_NO_RESOURCE;
            }
        }
    }

    for (ch = 0; ch < iface->num_channels; ++ch) {
        status = uct_ib_mlx5_devx_query_qp(
                &ep->channel_block->channels[ch].qp.super, in, sizeof(in), out,
                sizeof(out));
        if (status != UCS_OK) {
            return status;
        }

        ((uint32_t*)rx_token)[ch] = htobe32(
                UCT_IB_MLX5DV_GET(query_qp_out, out, qpc.next_rcv_psn));
    }

    *rx_token_length_p = length;
    return UCS_OK;
}

ucs_status_t uct_rc_gdaki_ep_failover_fail(uct_ep_h tl_ep)
{
    uct_rc_gdaki_ep_t *ep       = ucs_derived_of(tl_ep, uct_rc_gdaki_ep_t);
    uct_rc_gdaki_iface_t *iface = ucs_derived_of(tl_ep->iface,
                                                 uct_rc_gdaki_iface_t);
    ucs_status_t status;

    if (!ep->failover) {
        return UCS_ERR_INVALID_PARAM;
    }

    /* Operations on the channels that did not fail fail as well */
    status = uct_rc_gdaki_ep_invalidate(tl_ep, NULL);
    if (status != UCS_OK) {
        return status;
    }

    if (ep->dev_ep_init) {
        status = uct_rc_gdaki_ep_failover_set_error(iface, ep);
        if (status != UCS_OK) {
            return status;
        }

        if (ep->paused) {
            status = uct_rc_gdaki_failover_write_paused(iface, ep, 0);
            if (status != UCS_OK) {
                return status;
            }
        }
    }

    ucs_debug("ep %p: failed, device operations fail", ep);
    ep->paused = 0;
    return UCS_OK;
}
