import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { ArrowDown, ArrowUp, Trash2, X } from "lucide-react";
import { useEffect, useState } from "react";
import { Button } from "../../components/ui/Button";
import { Card } from "../../components/ui/Card";
import { Input } from "../../components/ui/Input";
import { OffsetPagination } from "../../components/ui/OffsetPagination";
import { Select } from "../../components/ui/Select";
import { useI18n } from "../../i18n";
import { formatApiErrorMessage } from "../../lib/error-message";
import { readPageSize, savePageSize } from "../../lib/page-size";
import { listNodes } from "../nodes/api";
import { assignPlatformLease } from "./api";
import type { PlatformLease } from "./types";

const ASSIGNMENT_PAGE_SIZE_OPTIONS = [25, 50, 100] as const;

type Props = {
  platformId: string;
  lease: PlatformLease | null;
  onClose: () => void;
};

export function LeaseAssignmentDialog({ platformId, lease, onClose }: Props) {
  const { t } = useI18n();
  const client = useQueryClient();
  const [account, setAccount] = useState(lease?.account ?? "");
  const [hops, setHops] = useState<{ hash: string; tag: string }[]>(lease?.hops ?? []);
  const [keyword, setKeyword] = useState("");
  const [debouncedKeyword, setDebouncedKeyword] = useState("");
  const [page, setPage] = useState(0);
  const [pageSize, setPageSize] = useState<number>(() =>
    readPageSize("lease-assignment-nodes", ASSIGNMENT_PAGE_SIZE_OPTIONS, ASSIGNMENT_PAGE_SIZE_OPTIONS[1]),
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
              {hops.map((hop, index) => (
                <div key={hop.hash} className="platform-op-item">
                  <span className="lease-node-cell" title={hop.tag || hop.hash}>
                    <strong>
                      {t("第 {{n}} 跳", { n: index + 1 })} · {hop.tag || hop.hash}
                    </strong>
                    <small>{hop.hash}</small>
                  </span>
                  <div className="lease-row-actions">
                    <Button
                      variant="ghost"
                      size="sm"
                      disabled={save.isPending || index === 0}
                      aria-label={t("上移")}
                      title={t("上移")}
                      onClick={() => moveHop(index, -1)}
                    >
                      <ArrowUp size={14} />
                    </Button>
                    <Button
                      variant="ghost"
                      size="sm"
                      disabled={save.isPending || index === hops.length - 1}
                      aria-label={t("下移")}
                      title={t("下移")}
                      onClick={() => moveHop(index, 1)}
                    >
                      <ArrowDown size={14} />
                    </Button>
                    <Button
                      variant="ghost"
                      size="sm"
                      disabled={save.isPending}
                      aria-label={t("移除第 {{n}} 跳", { n: index + 1 })}
                      title={t("移除")}
                      onClick={() => setHops(hops.filter((item) => item.hash !== hop.hash))}
                    >
                      <Trash2 size={14} />
                    </Button>
                  </div>
                </div>
              ))}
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

          <div className="field-group">
            <label className="field-label" htmlFor="assign-next">
              {t("添加第 {{n}} 跳", { n: hops.length + 1 })}
            </label>
            <Select
              id="assign-next"
              value=""
              disabled={save.isPending || nodes.isFetching}
              onChange={(event) => {
                const selected = nodes.data?.items.find((item) => item.node_hash === event.target.value);
                if (selected) {
                  setHops([...hops, { hash: selected.node_hash, tag: selected.display_tag || "" }]);
                }
              }}
            >
              <option value="">
                {t(nodes.isFetching ? "正在加载节点..." : total ? "选择节点" : "没有匹配的节点")}
              </option>
              {nodes.data?.items.map((item) => (
                <option
                  key={item.node_hash}
                  value={item.node_hash}
                  disabled={hops.some((hop) => hop.hash === item.node_hash)}
                >
                  {item.display_tag || item.node_hash} · {item.egress_ip}
                </option>
              ))}
            </Select>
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
            <Button variant="secondary" onClick={onClose} disabled={save.isPending}>
              {t("取消")}
            </Button>
          </div>
        </form>
      </Card>
    </div>
  );
}
