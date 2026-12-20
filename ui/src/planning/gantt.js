import { Play, Pause, ZoomIn, ZoomOut } from "lucide-vue-next";
import { makeLanes, statusNames, taskLabel, timelineWindow, WEEK, when } from "./model.js";

export default {
  components: { Play, Pause, ZoomIn, ZoomOut },
  props: { board: Object, horizon: Number, selected: String, compare: Boolean },
  emits: ["select"],
  data() { return { focus: true, zoom: 1, position: 0, timer: null, statusNames }; },
  computed: {
    lanes() { return makeLanes(this.board); },
    span() { return timelineWindow(this.board, this.horizon, this.focus, this.compare); },
    week() { return this.horizon === WEEK; },
    steps() { return (this.week ? 7 : 6) * this.zoom; },
    replay() { return this.board.mode === "replay"; },
    finished() { return this.board.plan.entries.filter(item => item.end <= this.position).length; },
  },
  watch: {
    board() { this.restart(); this.$nextTick(this.reveal); },
    span() { this.restart(); this.$nextTick(this.reveal); },
    zoom() { this.$nextTick(this.reveal); },
    selected() { this.$nextTick(this.reveal); },
  },
  mounted() { this.reveal(); },
  beforeUnmount() { this.pause(); },
  methods: {
    when, taskLabel,
    tick(index) {
      const offset = Math.round(this.span * index / this.steps);
      if (this.week) return when(this.board.anchor, offset, this.zoom === 1 ? "date" : "full");
      const previous = Math.max(0, offset - this.span / this.steps);
      const crossing = when(this.board.anchor, offset, "date") !== when(this.board.anchor, previous, "date");
      return (crossing ? "次日 " : "") + when(this.board.anchor, offset, "time");
    },
    reveal() {
      const scroll = this.$refs.scroll;
      const bar = scroll?.querySelector('.pc-block[aria-pressed="true"]');
      if (!bar) return;
      const area = scroll.getBoundingClientRect();
      const axis = scroll.querySelector(".pc-axis .pc-machine").getBoundingClientRect();
      const box = bar.getBoundingClientRect();
      if (box.left < axis.right || box.right > area.right) {
        scroll.scrollLeft += box.left - axis.right - Math.max(8, (area.right - axis.right - box.width) / 2);
      }
      if (box.top < axis.bottom || box.bottom > area.bottom) {
        scroll.scrollTop += box.top - axis.bottom - 10;
      }
    },
    pause() { clearInterval(this.timer); this.timer = null; },
    restart() { this.pause(); this.position = 0; },
    play() {
      if (this.timer) return this.pause();
      if (this.position >= this.span) this.position = 0;
      this.timer = setInterval(() => {
        this.position = Math.min(this.span, this.position + Math.ceil(this.span / 120));
        if (this.position >= this.span) this.pause();
      }, 120);
    },
    geometry(start, end) {
      return { left: 100 * start / this.span + "%", width: 100 * (Math.min(end, this.span) - start) / this.span + "%" };
    },
    describe(item) {
      return taskLabel(item.task) + "，" + when(this.board.anchor, item.start) + " 至 " + when(this.board.anchor, item.end)
        + "，优先级 " + item.task.priority;
    },
    tone(item) {
      if (item.task.deadline != null && item.end > item.task.deadline) return "late";
      return item.task.priority >= 8 ? "urgent" : "normal";
    },
  },
  template: `
    <div class="pc-chart">
      <div v-if="replay" class="pc-replay">
        <button type="button" class="pc-icon" @click="play" :aria-label="timer ? '暂停回放' : '播放排程'">
          <component :is="timer ? 'Pause' : 'Play'" :size="16" /></button>
        <time>{{ when(board.anchor, position) }}</time>
        <input type="range" min="0" :max="span" v-model.number="position" @input="pause" aria-label="回放进度" />
        <span>预计完成 {{ finished }} 项</span>
      </div>
      <div class="pc-scroll" ref="scroll" role="region" tabindex="0" aria-label="设备排程甘特图，可水平滚动">
        <div class="pc-grid" :class="{ 'pc-compare': compare }"
          :style="{ '--steps': steps, width: 100 * zoom + '%', minWidth: 695 * zoom + 'px' }">
          <div class="pc-lane pc-axis">
            <span class="pc-machine">设备 / 并发位</span>
            <div class="pc-ticks"><span v-for="step in steps + 1" :key="step"
              :style="{ left: 100 * (step-1) / steps + '%' }">
              {{ tick(step - 1) }}
            </span></div>
          </div>
          <div class="pc-lane" v-for="row in lanes" :key="row.resource.id + '/' + row.slot">
            <div class="pc-machine" :title="row.resource.name">
              <span class="pc-ellipsis">{{ row.resource.name }}</span>
              <small><i class="pc-dot" :class="row.resource.status"></i>{{ row.available === null ? '等待回执' : statusNames[row.resource.status] }}
                <template v-if="row.resource.capacity > 1"> · {{ row.slot }} 号位</template>
              </small>
            </div>
            <div class="pc-track">
              <span v-if="row.available === null || ['maintenance', 'offline', 'uncertain'].includes(row.resource.status)" class="pc-unavailable"
                :style="geometry(0, span)" :title="row.available === null ? '暂无可靠的释放时间' : statusNames[row.resource.status]"></span>
              <span v-else-if="row.available > 0" class="pc-unavailable" :style="geometry(0, row.available)"
                :title="'预计 ' + when(board.anchor, row.available) + ' 可用'"></span>
              <button type="button" v-for="item in row.entries" :key="item.id"
                class="pc-block" :class="[tone(item), { 'is-done': replay && item.end <= position }]"
                :style="geometry(item.start, item.end)" :aria-label="describe(item)"
                :title="describe(item)" :aria-pressed="item.id === selected" @click="$emit('select', item.id)">
                <span v-if="item.end - item.start >= span * .04">{{ taskLabel(item.task) }}</span>
              </button>
              <template v-if="compare">
                <span v-for="item in row.baseline" :key="'base-' + item.id" class="pc-base"
                  :class="{ selected: item.id === selected }" :style="geometry(item.start, item.end)"
                  :title="board.baseLabel + ' · ' + describe(item)"></span>
              </template>
              <i v-if="replay" class="pc-playhead" :style="{ left: position * 100 / span + '%' }"></i>
            </div>
          </div>
        </div>
      </div>
      <div class="pc-legend">
        <span><i></i>常规</span><span><i class="urgent"></i>优先级 ≥ 8</span>
        <span><i class="late"></i>预计超期</span><span><i class="pc-unavailable"></i>占用 / 不可用</span>
        <span v-if="compare"><i class="pc-base"></i>{{ board.baseLabel }}</span>
        <div v-if="board.plan.entries.length" class="pc-zoom">
          <button class="pc-icon" aria-label="缩小时间轴" :disabled="zoom === 1" @click="zoom /= 2"><ZoomOut :size="15" /></button>
          {{ zoom }}×
          <button class="pc-icon" aria-label="放大时间轴" :disabled="zoom === 8" @click="zoom *= 2"><ZoomIn :size="15" /></button>
        </div>
        <button v-if="!week && board.plan.entries.length" type="button" class="pc-link" @click="focus = !focus">
          {{ focus ? '显示完整 24 小时' : '聚焦任务' }}</button>
      </div>
    </div>`,
};
