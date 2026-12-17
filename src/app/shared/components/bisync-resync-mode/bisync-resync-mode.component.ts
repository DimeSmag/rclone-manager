import { ChangeDetectionStrategy, Component, input, output } from '@angular/core';
import { MatFormFieldModule } from '@angular/material/form-field';
import { MatSelectModule } from '@angular/material/select';
import { BISYNC_RESYNC_MODES, BisyncResyncMode } from '@app/types';
import { TranslatePipe } from '@ngx-translate/core';

@Component({
  selector: 'app-bisync-resync-mode',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [MatFormFieldModule, MatSelectModule, TranslatePipe],
  template: `
    <p role="note">{{ 'modals.bisyncResync.warning' | translate }}</p>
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
})
export class BisyncResyncModeComponent {
  readonly mode = input.required<BisyncResyncMode | null>();
  readonly modeChange = output<BisyncResyncMode>();
  protected readonly modes = BISYNC_RESYNC_MODES;
}
