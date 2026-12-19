import { ChangeDetectionStrategy, Component, input, output } from '@angular/core';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatSelectModule } from '@angular/material/select';
import { BISYNC_RESYNC_MODES, BisyncResyncMode } from '@app/types';
import { TranslatePipe } from '@ngx-translate/core';
import { AlertBannerComponent } from '../alert-banner/alert-banner.component';

@Component({
  selector: 'app-bisync-resync-mode',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [MatFormFieldModule, MatSelectModule, TranslatePipe, AlertBannerComponent],
  template: `
    <app-alert-banner
      severity="warning"
      [description]="'modals.bisyncResync.warning' | translate"
    />
    <mat-form-field>
      <mat-label>{{ 'modals.bisyncResync.mode' | translate }}</mat-label>
      <mat-select [value]="mode()" (selectionChange)="modeChange.emit($event.value)">
        @for (option of modes; track option) {
          <mat-option [value]="option">
            {{ 'modals.bisyncResync.modes.' + option | translate }}
          </mat-option>
        }
      </mat-select>
    </mat-form-field>
    <p>{{ 'modals.bisyncResync.help' | translate }}</p>
  `,
  styles: `
    :host {
      display: flex;
      flex-direction: column;
      gap: var(--space-sm);
    }
    p {
      margin: 0;
    }
  `,
})
export class BisyncResyncModeComponent {
  readonly mode = input.required<BisyncResyncMode | null>();
  readonly modeChange = output<BisyncResyncMode>();
  protected readonly modes = BISYNC_RESYNC_MODES;
}
