import { defineComponent, h } from "vue";
import { flushPromises, mount } from "@vue/test-utils";
import { createPinia } from "pinia";
import { beforeEach, describe, expect, it, vi } from "vitest";

import type { AdminGroup } from "@/types";
import GroupsView from "@/views/admin/GroupsView.vue";

const {
  listGroups,
  getModelAllowlistCandidates,
  getUsageSummary,
  getCapacitySummary,
  getLiveCapability,
  createGroup,
  updateGroup,
} = vi.hoisted(() => ({
  listGroups: vi.fn(),
  getModelAllowlistCandidates: vi.fn(),
  getUsageSummary: vi.fn(),
  getCapacitySummary: vi.fn(),
  getLiveCapability: vi.fn(),
  createGroup: vi.fn(),
  updateGroup: vi.fn(),
}));

vi.mock("@/api/admin", () => ({
  adminAPI: {
    groups: {
      list: listGroups,
      getAll: vi.fn(),
      getModelAllowlistCandidates,
      getUsageSummary,
      getCapacitySummary,
      getLiveCapability,
      create: createGroup,
      update: updateGroup,
      delete: vi.fn(),
      duplicate: vi.fn(),
      updateSortOrder: vi.fn(),
    },
    accounts: {
      list: vi.fn(),
      getById: vi.fn(),
    },
  },
}));

vi.mock("@/stores/app", () => ({
  useAppStore: () => ({
    showError: vi.fn(),
    showSuccess: vi.fn(),
  }),
}));

vi.mock("@/stores/onboarding", () => ({
  useOnboardingStore: () => ({
    isCurrentStep: vi.fn(() => false),
    nextStep: vi.fn(),
  }),
}));

vi.mock("vue-i18n", async () => {
  const actual = await vi.importActual<typeof import("vue-i18n")>("vue-i18n");
  return {
    ...actual,
    useI18n: () => ({ t: (key: string) => key }),
  };
});

const baseGroup = {
  id: 42,
  name: "OpenAI-Group",
  description: null,
  platform: "openai",
  rate_multiplier: 1,
  rpm_limit: 0,
  is_exclusive: false,
  status: "active",
  subscription_type: "standard",
  daily_limit_usd: null,
  weekly_limit_usd: null,
  monthly_limit_usd: null,
  long_context_pricing_enabled: true,
  force_openai_fast: false,
  force_openai_ultrafast: false,
  free_openai_fast: false,
  model_pricing: [],
  profit_control_enabled: false,
  profit_min_margin: 0,
  profit_safety_buffer: 0,
  allow_image_generation: false,
  allow_batch_image_generation: false,
  image_rate_independent: false,
  image_rate_multiplier: 1,
  batch_image_discount_multiplier: 0.5,
  batch_image_hold_multiplier: 0.6,
  image_price_1k: null,
  image_price_2k: null,
  image_price_4k: null,
  video_rate_independent: false,
  video_rate_multiplier: 1,
  video_price_480p: null,
  video_price_720p: null,
  video_price_1080p: null,
  web_search_price_per_call: null,
  search_price_per_1k: null,
  audio_realtime_price_per_min: null,
  audio_tts_price_per_million_chars: null,
  audio_stt_price_per_hour: null,
  peak_rate_enabled: false,
  peak_start: "",
  peak_end: "",
  peak_rate_multiplier: 1,
  claude_code_only: false,
  allowed_client_os: [],
  fallback_group_id: null,
  fallback_group_id_on_invalid_request: null,
  allow_messages_dispatch: false,
  allow_live: false,
  require_oauth_only: false,
  require_privacy_set: false,
  created_at: "2026-09-05T00:00:00Z",
  updated_at: "2026-09-05T00:00:00Z",
  model_routing: null,
  model_routing_enabled: false,
  mcp_xml_inject: true,
  supported_model_scopes: [],
  account_count: 1,
  active_account_count: 1,
  rate_limited_account_count: 0,
  models_list_config: undefined,
  codex_models_manifest_config: {
    enabled: false,
    account_ids: [],
    fallback_to_scheduler: false,
  },
  sort_order: 10,
} satisfies AdminGroup;

const AppLayoutStub = defineComponent({
  template: "<main><slot /></main>",
});

const TablePageLayoutStub = defineComponent({
  template:
    '<section><slot name="filters" /><slot name="table" /><slot name="pagination" /></section>',
});

const DataTableStub = defineComponent({
  props: {
    data: { type: Array, default: () => [] },
  },
  template:
    '<div><div v-for="row in data" :key="row.id"><slot name="cell-name" :row="row" :value="row.name" /><slot name="cell-actions" :row="row" /></div></div>',
});

const BaseDialogStub = defineComponent({
  props: {
    show: { type: Boolean, default: false },
  },
  template: '<div v-if="show"><slot /><slot name="footer" /></div>',
});

const ValidatingFieldStub = defineComponent({
  setup(_, { expose }) {
    expose({ validate: () => true, resetValidation: () => undefined });
    return () => h("div");
  },
});

const mountView = () =>
  mount(GroupsView, {
    global: {
      plugins: [createPinia()],
      stubs: {
        AppLayout: AppLayoutStub,
        TablePageLayout: TablePageLayoutStub,
        DataTable: DataTableStub,
        Pagination: true,
        BaseDialog: BaseDialogStub,
        ConfirmDialog: true,
        EmptyState: true,
        Select: true,
        PlatformIcon: true,
        Icon: true,
        HelpTooltip: true,
        GroupCapacityBadge: true,
        GroupRateMultipliersModal: true,
        GroupRPMOverridesModal: true,
        ReasoningEffortPolicyFields: ValidatingFieldStub,
        CodexManifestAccountsField: ValidatingFieldStub,
        PricingEntryCard: true,
        VueDraggable: true,
      },
    },
  });

describe("GroupsView allowed_client_os", () => {
  beforeEach(() => {
    localStorage.clear();
    listGroups.mockReset();
    getModelAllowlistCandidates.mockReset();
    getUsageSummary.mockReset();
    getCapacitySummary.mockReset();
    getLiveCapability.mockReset();
    createGroup.mockReset();
    updateGroup.mockReset();

    getModelAllowlistCandidates.mockResolvedValue([]);
    getUsageSummary.mockResolvedValue([]);
    getCapacitySummary.mockResolvedValue([]);
    getLiveCapability.mockResolvedValue({ supported: false });
    createGroup.mockResolvedValue({});
    updateGroup.mockResolvedValue({});
  });

  it("renders table badge only when allowed_client_os is restricted", async () => {
    listGroups.mockResolvedValue({
      items: [
        { ...baseGroup, id: 1, name: "Unrestricted", allowed_client_os: [] },
        {
          ...baseGroup,
          id: 2,
          name: "WinMac",
          allowed_client_os: ["windows", "macos"],
        },
      ],
      total: 2,
      page: 1,
      page_size: 20,
      pages: 1,
    });

    const wrapper = mountView();
    await flushPromises();

    const badges = wrapper.findAll('[data-testid="group-allowed-client-os-badge"]');
    expect(badges).toHaveLength(1);
    expect(badges[0].text()).toContain("admin.groups.clientOS.options.windows");
    expect(badges[0].text()).toContain("admin.groups.clientOS.options.macos");

    wrapper.unmount();
  });

  it("loads, updates, and clears allowed_client_os in edit modal across platforms", async () => {
    listGroups.mockResolvedValue({
      items: [{ ...baseGroup, allowed_client_os: ["windows"] }],
      total: 1,
      page: 1,
      page_size: 20,
      pages: 1,
    });

    const wrapper = mountView();
    await flushPromises();

    const editButton = wrapper
      .findAll("button")
      .find((b) => b.text().includes("common.edit"));
    await editButton!.trigger("click");
    await flushPromises();

    const winBox = wrapper.get<HTMLInputElement>('[data-testid="edit-client-os-windows"]');
    const macBox = wrapper.get<HTMLInputElement>('[data-testid="edit-client-os-macos"]');
    const linuxBox = wrapper.get<HTMLInputElement>('[data-testid="edit-client-os-linux"]');

    expect(winBox.element.checked).toBe(true);
    expect(macBox.element.checked).toBe(false);
    expect(linuxBox.element.checked).toBe(false);

    // Add macOS -> submits ["windows", "macos"]
    await macBox.trigger("change");
    await wrapper.get("#edit-group-form").trigger("submit");
    await flushPromises();
    expect(updateGroup).toHaveBeenCalledTimes(1);
    expect(updateGroup.mock.calls[0][1].allowed_client_os).toEqual([
      "windows",
      "macos",
    ]);

    // Uncheck both -> clears back to []
    updateGroup.mockClear();
    await editButton!.trigger("click");
    await flushPromises();
    await wrapper.get('[data-testid="edit-client-os-windows"]').trigger("change");
    await wrapper.get("#edit-group-form").trigger("submit");
    await flushPromises();
    expect(updateGroup).toHaveBeenCalledTimes(1);
    expect(updateGroup.mock.calls[0][1].allowed_client_os).toEqual([]);

    wrapper.unmount();
  });

  it("submits selected allowed_client_os from create modal", async () => {
    listGroups.mockResolvedValue({
      items: [],
      total: 0,
      page: 1,
      page_size: 20,
      pages: 1,
    });

    const wrapper = mountView();
    await flushPromises();

    await wrapper.get('[data-tour="groups-create-btn"]').trigger("click");
    await flushPromises();

    await wrapper.get('#create-group-form input[data-tour="group-form-name"]').setValue("Mac Only Group");
    await wrapper.get('[data-testid="create-client-os-macos"]').trigger("change");
    await wrapper.get("#create-group-form").trigger("submit");
    await flushPromises();

    expect(createGroup).toHaveBeenCalledTimes(1);
    expect(createGroup.mock.calls[0][0].allowed_client_os).toEqual(["macos"]);

    wrapper.unmount();
  });
});
