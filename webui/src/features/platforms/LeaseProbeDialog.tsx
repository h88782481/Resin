import { useMutation, useQueryClient } from "@tanstack/react-query";
import { AlertTriangle, RefreshCw, X } from "lucide-react";
import { useEffect, useRef } from "react";
import { Badge } from "../../components/ui/Badge";
import { Button } from "../../components/ui/Button";
import { Card } from "../../components/ui/Card";
import { useI18n } from "../../i18n";
import { formatApiErrorMessage } from "../../lib/error-message";
import { getRegionName } from "../nodes/regions";
import { probePlatformLease } from "./api";
import type { PlatformLease } from "./types";

type Props = {
  platformId: string;
  lease: PlatformLease;
  onClose: () => void;
};

function formatHopLatency(ms: number): string {
  if (!Number.isFinite(ms) || ms <= 0) {
    return "<1 ms";
  }
  if (ms < 1) {
    return "<1 ms";
  }
  return `${Math.round(ms)} ms`;
}

export function LeaseProbeDialog({ platformId, lease, onClose }: Props) {
  const { t } = useI18n();
  const client = useQueryClient();
  const startedRef = useRef(false);

  const probe = useMutation({
    mutationFn: () => probePlatformLease(platformId, lease.account),
    onSuccess: async () => {
      await Promise.all([
        client.invalidateQueries({ queryKey: ["platform-leases", platformId] }),
        client.invalidateQueries({ queryKey: ["platform-monitor"] }),
        client.invalidateQueries({ queryKey: ["nodes"] }),
      ]);
    },
  });

  useEffect(() => {
    if (!startedRef.current) {
      startedRef.current = true;
      probe.mutate();
    }
  }, [probe]);

  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape" && !probe.isPending) {
        onClose();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [onClose, probe.isPending]);

  const result = probe.data;
  const regionCode = result?.region?.toUpperCase() ?? "";
  const regionName = regionCode ? getRegionName(regionCode) : undefined;
  const regionLabel = regionCode ? (regionName ? `${regionCode} (${regionName})` : regionCode) : "";

  return (
    <div
      className="modal-overlay"
      role="dialog"
      aria-modal="true"
      aria-labelledby="lease-probe-title"
      onClick={(event) => {
        if (event.target === event.currentTarget && !probe.isPending) {
          onClose();
        }
      }}
    >
      <Card className="modal-card">
        <div className="modal-header">
          <h3 id="lease-probe-title">
            {t("链路测试")} · {lease.account}
          </h3>
          <Button variant="ghost" size="sm" aria-label={t("关闭")} onClick={onClose} disabled={probe.isPending}>
            <X size={16} />
          </Button>
        </div>

        <div className="form-grid single-column">
          {probe.isPending ? (
            <p className="muted">
              <RefreshCw size={14} className="spin" style={{ marginRight: 6, verticalAlign: "text-bottom" }} />
              {t("正在测试各跳延迟与出口 IP...")}
            </p>
          ) : null}

          {probe.isError ? (
            <div className="callout callout-error" role="alert">
              <AlertTriangle size={14} />
              <span>{formatApiErrorMessage(probe.error, t)}</span>
            </div>
          ) : null}

          {result ? (
            <>
              <div className="row-gap-sm">
                {result.hops.map((hop, index) => {
                  const segment =
                    index === 0
                      ? t("本机 → 第 {{n}} 跳", { n: 1 })
                      : t("第 {{from}} 跳 → 第 {{to}} 跳", { from: index, to: index + 1 });
                  return (
                    <div key={hop.hash} className="platform-op-item" style={{ alignItems: "center" }}>
                      <span className="lease-node-cell" title={hop.tag || hop.hash}>
                        <strong>
                          {t("第 {{n}} 跳", { n: index + 1 })} · {hop.tag || hop.hash}
                        </strong>
                        <small>
                          {segment} · {hop.hash}
                        </small>
                      </span>
                      <Badge variant="info">{formatHopLatency(hop.latency_ms)}</Badge>
                    </div>
                  );
                })}
              </div>

              <div className="platform-op-item" style={{ alignItems: "center" }}>
                <span className="lease-node-cell">
                  <strong>
                    {t("出口 IP")}：{result.egress_ip || "-"}
                    {regionLabel ? ` · ${regionLabel}` : ""}
                  </strong>
                  <small>{t("最后一跳出口")}</small>
                </span>
                <Badge variant="success">
                  {t("总延迟")} {formatHopLatency(result.total_latency_ms)}
                </Badge>
              </div>
            </>
          ) : null}

          <div className="detail-actions">
            <Button type="button" onClick={() => probe.mutate()} disabled={probe.isPending}>
              {probe.isPending ? t("测试中...") : t("重新测试")}
            </Button>
            <Button type="button" variant="secondary" onClick={onClose} disabled={probe.isPending}>
              {t("关闭")}
            </Button>
          </div>
        </div>
      </Card>
    </div>
  );
}
