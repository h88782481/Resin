import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { ArrowDown, ArrowUp, Plus, Trash2, X } from "lucide-react";
import { useEffect, useState } from "react";
import { Badge } from "../../components/ui/Badge";
import { Button } from "../../components/ui/Button";
import { Card } from "../../components/ui/Card";
import { Input } from "../../components/ui/Input";
import { OffsetPagination } from "../../components/ui/OffsetPagination";
import { useI18n } from "../../i18n";
import { formatApiErrorMessage } from "../../lib/error-message";
import { readPageSize, savePageSize } from "../../lib/page-size";
import { listNodes } from "../nodes/api";
import { getRegionName } from "../nodes/regions";
import { assignPlatformLease } from "./api";
import type { PlatformLease } from "./types";

const ASSIGNMENT_PAGE_SIZE_OPTIONS = [25, 50, 100] as const;

type Props = {
  platformId: string;
  lease: PlatformLease | null;
  onClose: () => void;
};

function formatRegion(region?: string): string {
  const code = region?.toUpperCase() ?? "";
  if (!code) return "";
  const name = getRegionName(code);
  return name ? `${code} (${name})` : code;
}

export function LeaseAssignmentDialog({ platformId, lease, onClose }: Props) {
  const { t } = useI18n();
  const client = useQueryClient();
  const [account, setAccount] = useState(lease?.account ?? "");
  const [hops, setHops] = useState<{ hash: string; tag: string }[]>(lease?.hops ?? []);
  const [keyword, setKeyword] = useState("");
  const [debouncedKeyword, setDebouncedKeyword] = useState("");
  const [page, setPage] = useState(0);
  const [pageSize, setPageSize] = useState<number>(() =>
    readPageSize("lease-assignment-nodes", ASSIGNMENT_PAGE_SIZE_OPTIONS, ASSIGNMENT_PAGE_SIZE_OPTIONS[0]),
  );

  useEffect(() => {
    const timer = window.setTimeout(() => {
      setDebouncedKeyword(keyword.trim());
      setPage(0);
    }, 250);
    return () => window.clearTimeout(timer);
  }, [keyword]);

  const nodes = useQuery({
    queryKey: ["assignment-nodes", platformId, debouncedKeyword, page, pageSize],
    queryFn: () =>
      listNodes({
        platform_id: platformId,
        tag_keyword: debouncedKeyword,
        offset: page * pageSize,
        limit: pageSize,
      }),
  });

  const save = useMutation({
    mutationFn: () =>
      assignPlatformLease(
        platformId,
        lease ? lease.account : account.trim(),
        hops.map((hop) => hop.hash),
      ),
    onSuccess: async () => {
      await Promise.all([
        client.invalidateQueries({ queryKey: ["platform-leases", platformId] }),
        client.invalidateQueries({ queryKey: ["platform-monitor"] }),
      ]);
      onClose();
    },
  });

  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape" && !save.isPending) {
        onClose();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [onClose, save.isPending]);

  const moveHop = (index: number, delta: -1 | 1) => {
    const target = index + delta;
    if (target < 0 || target >= hops.length) return;
    const next = [...hops];
    [next[index], next[target]] = [next[target], next[index]];
    setHops(next);
  };

  const total = nodes.data?.total ?? 0;
  const items = nodes.data?.items ?? [];
  const error = save.error ?? nodes.error;
  const canSave = account.trim().length > 0 && hops.length > 0 && !save.isPending;

  return (
    <div
      className="modal-overlay"
      role="dialog"
      aria-modal="true"
      aria-labelledby="assign-title"
      onClick={(event) => {
        if (event.target === event.currentTarget && !save.isPending) {
          onClose();
        }
      }}
    >
      <Card className="modal-card">
        <div className="modal-header">
          <h3 id="assign-title">
            {lease ? `${t("分配节点")} · ${lease.account}` : t("分配账号")}
          </h3>
          <Button variant="ghost" size="sm" aria-label={t("关闭")} onClick={onClose} disabled={save.isPending}>
            <X size={16} />
          </Button>
        </div>

        <p className="muted">{t("流量按所选顺序经过各跳，最后一跳为出口。")}</p>

        <form
          className="form-grid single-column"
          onSubmit={(event) => {
            event.preventDefault();
            if (canSave) {
              save.mutate();
            }
          }}
        >
          {!lease ? (
            <div className="field-group">
              <label className="field-label" htmlFor="assign-account">
                {t("账号")}
              </label>
              <Input
                id="assign-account"
                value={account}
                disabled={save.isPending}
                onChange={(event) => setAccount(event.target.value)}
                placeholder={t("输入要预分配的账号")}
              />
            </div>
          ) : null}

          {hops.length > 0 ? (
            <div className="row-gap-sm">
              {hops.map((hop, index) => {
                const isExit = index === hops.length - 1;
                return (
                  <div key={hop.hash} className="platform-op-item" style={{ alignItems: "center" }}>
                    <span className="lease-node-cell" title={hop.tag || hop.hash}>
                      <strong>
                        {t("第 {{n}} 跳", { n: index + 1 })} · {hop.tag || hop.hash}
                      </strong>
                      <small>{hop.hash}</small>
                    </span>
                    <div className="lease-row-actions">
                      {isExit ? <Badge variant="success">{t("最后一跳出口")}</Badge> : null}
                      <Button
                        type="button"
                        variant="ghost"
                        size="sm"
                        style={{ width: "auto" }}
                        disabled={save.isPending || index === 0}
                        aria-label={t("上移")}
                        title={t("上移")}
                        onClick={() => moveHop(index, -1)}
                      >
                        <ArrowUp size={14} />
                      </Button>
                      <Button
                        type="button"
                        variant="ghost"
                        size="sm"
                        style={{ width: "auto" }}
                        disabled={save.isPending || index === hops.length - 1}
                        aria-label={t("下移")}
                        title={t("下移")}
                        onClick={() => moveHop(index, 1)}
                      >
                        <ArrowDown size={14} />
                      </Button>
                      <Button
                        type="button"
                        variant="ghost"
                        size="sm"
                        style={{ width: "auto" }}
                        disabled={save.isPending}
                        aria-label={t("移除第 {{n}} 跳", { n: index + 1 })}
                        title={t("移除")}
                        onClick={() => setHops(hops.filter((item) => item.hash !== hop.hash))}
                      >
                        <Trash2 size={14} />
                      </Button>
                    </div>
                  </div>
                );
              })}
            </div>
          ) : null}

          <div className="field-group">
            <label className="field-label" htmlFor="assign-search">
              {t("搜索平台可用节点")}
            </label>
            <Input
              id="assign-search"
              type="search"
              value={keyword}
              disabled={save.isPending}
              onChange={(event) => setKeyword(event.target.value)}
            />
          </div>

          <div
            className="row-gap-sm"
            style={{ maxHeight: 240, overflowY: "auto", paddingRight: 2 }}
          >
            {nodes.isFetching && items.length === 0 ? (
              <p className="muted">{t("正在加载节点...")}</p>
            ) : items.length === 0 ? (
              <p className="muted">{t("没有匹配的节点")}</p>
            ) : (
              items.map((item) => {
                const selectedIndex = hops.findIndex((hop) => hop.hash === item.node_hash);
                const regionText = formatRegion(item.region);
                const metaParts = [item.egress_ip, regionText].filter(Boolean);
                const latencyMs = item.reference_latency_ms;
                const buildBroken = !item.has_outbound && !item.chain_proxy && Boolean(item.last_error);
                return (
                  <div key={item.node_hash} className="platform-op-item" style={{ alignItems: "center", padding: "8px 10px" }}>
                    <span className="lease-node-cell" title={item.display_tag || item.node_hash}>
                      <strong>{item.display_tag || item.node_hash}</strong>
                      <small>{metaParts.length > 0 ? metaParts.join(" · ") : item.node_hash}</small>
                    </span>
                    <div className="lease-row-actions">
                      {buildBroken ? (
                        <Badge variant="danger">{t("错误")}</Badge>
                      ) : item.circuit_open_since ? (
                        item.failure_count === 0 ? (
                          <Badge variant="muted">{t("待测")}</Badge>
                        ) : (
                          <Badge variant="warning">{t("熔断")}</Badge>
                        )
                      ) : latencyMs != null && latencyMs > 0 ? (
                        <Badge variant="info">{`${Math.round(latencyMs)} ms`}</Badge>
                      ) : null}
                      {selectedIndex >= 0 ? (
                        <Badge variant="accent">{t("第 {{n}} 跳", { n: selectedIndex + 1 })}</Badge>
                      ) : (
                        <Button
                          type="button"
                          variant="secondary"
                          size="sm"
                          style={{ width: "auto" }}
                          disabled={save.isPending || buildBroken}
                          onClick={() =>
                            setHops([...hops, { hash: item.node_hash, tag: item.display_tag || "" }])
                          }
                        >
                          <Plus size={14} />
                          {t("添加第 {{n}} 跳", { n: hops.length + 1 })}
                        </Button>
                      )}
                    </div>
                  </div>
                );
              })
            )}
          </div>

          {total > pageSize || page > 0 ? (
            <OffsetPagination
              page={page}
              totalPages={Math.ceil(total / pageSize)}
              totalItems={total}
              pageSize={pageSize}
              pageSizeOptions={[...ASSIGNMENT_PAGE_SIZE_OPTIONS]}
              onPageChange={setPage}
              onPageSizeChange={(size) => {
                savePageSize("lease-assignment-nodes", size);
                setPageSize(size);
                setPage(0);
              }}
            />
          ) : null}

          {error ? (
            <p className="field-error" role="alert">
              {formatApiErrorMessage(error, t)}
            </p>
          ) : null}

          <div className="detail-actions">
            <Button type="submit" disabled={!canSave}>
              {save.isPending ? t("保存中...") : t("保存分配")}
            </Button>
            <Button type="button" variant="secondary" onClick={onClose} disabled={save.isPending}>
              {t("取消")}
            </Button>
          </div>
        </form>
      </Card>
    </div>
  );
}
